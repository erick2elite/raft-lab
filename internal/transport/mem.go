package transport

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"raft-lab/internal/raft"
)

var (
	ErrPartitioned = errors.New("transport: link partitioned")
	ErrNodeDown    = errors.New("transport: node down")
	ErrNoHandler   = errors.New("transport: no handler registered for target")
	ErrDropped     = errors.New("transport: message dropped")
)

// Handler delivers an inbound RPC to a node and awaits its reply.
type Handler func(ctx context.Context, msg raft.Message) (raft.Message, error)

// MemTransport is an in-process Transport that owns the cluster fault matrix.
type MemTransport struct {
	mu         sync.RWMutex
	nodes      map[int]bool
	partitions map[int]map[int]bool // blocked iff partitions[a][b] is true
	groups     [][]int
	down       map[int]bool
	paused     map[int]chan struct{} // open channel while node is paused; closed on resume
	dropRate   map[[2]int]float64
	delay      map[[2]int]time.Duration
	handlers   map[int]Handler
	rngMu      sync.Mutex
	rng        *rand.Rand
}

// NewMemTransport constructs an unpartitioned MemTransport for the given node IDs.
func NewMemTransport(nodeIDs []int) *MemTransport {
	nodes := make(map[int]bool, len(nodeIDs))
	partitions := make(map[int]map[int]bool, len(nodeIDs))
	initialGroup := make([]int, len(nodeIDs))
	copy(initialGroup, nodeIDs)
	for _, id := range nodeIDs {
		nodes[id] = true
		partitions[id] = make(map[int]bool)
	}
	return &MemTransport{
		nodes:      nodes,
		partitions: partitions,
		groups:     [][]int{initialGroup},
		down:       make(map[int]bool),
		paused:     make(map[int]chan struct{}),
		dropRate:   make(map[[2]int]float64),
		delay:      make(map[[2]int]time.Duration),
		handlers:   make(map[int]Handler),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Register binds a node's RPC handler.
func (t *MemTransport) Register(id int, h Handler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handlers[id] = h
}

// Unregister removes a node's RPC handler.
func (t *MemTransport) Unregister(id int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.handlers, id)
}

// SetPartition applies bidirectional network partitions.
// A single group heals all partitions. Groups must cover every known node exactly once.
func (t *MemTransport) SetPartition(groups [][]int) error {
	if len(groups) == 0 {
		return fmt.Errorf("partition groups cannot be empty")
	}

	seen := make(map[int]int, len(t.nodes))
	for gi, g := range groups {
		if len(g) == 0 {
			return fmt.Errorf("partition group %d cannot be empty", gi)
		}
		for _, id := range g {
			if !t.nodes[id] {
				return fmt.Errorf("unknown node id %d in partition group", id)
			}
			if _, dup := seen[id]; dup {
				return fmt.Errorf("duplicate node id %d in partition groups", id)
			}
			seen[id] = gi
		}
	}
	if len(seen) != len(t.nodes) {
		return fmt.Errorf("partition groups cover %d nodes, expected %d", len(seen), len(t.nodes))
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	for id := range t.nodes {
		t.partitions[id] = make(map[int]bool)
	}
	for a, ga := range seen {
		for b, gb := range seen {
			if ga != gb {
				t.partitions[a][b] = true
			}
		}
	}

	copied := make([][]int, len(groups))
	for i, g := range groups {
		copied[i] = append([]int(nil), g...)
	}
	t.groups = copied
	return nil
}

// Partitions returns a copy of the current partition groups.
func (t *MemTransport) Partitions() [][]int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([][]int, len(t.groups))
	for i, g := range t.groups {
		out[i] = append([]int(nil), g...)
	}
	return out
}

// SetDown marks a node unreachable (simulated crash / stop).
func (t *MemTransport) SetDown(id int, down bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if down {
		t.down[id] = true
	} else {
		delete(t.down, id)
	}
}

// Pause freezes or resumes message processing for a node while keeping it "live" on the network.
func (t *MemTransport) Pause(id int, paused bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ch, currentlyPaused := t.paused[id]
	if paused && !currentlyPaused {
		t.paused[id] = make(chan struct{})
	} else if !paused && currentlyPaused {
		close(ch)
		delete(t.paused, id)
	}
}

// SetDropRate configures a packet drop probability [0, 1] on link from -> to.
func (t *MemTransport) SetDropRate(from, to int, rate float64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if rate <= 0 {
		delete(t.dropRate, [2]int{from, to})
		return
	}
	t.dropRate[[2]int{from, to}] = rate
}

// SetDelay configures artificial latency on link from -> to.
func (t *MemTransport) SetDelay(from, to int, d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if d <= 0 {
		delete(t.delay, [2]int{from, to})
		return
	}
	t.delay[[2]int{from, to}] = d
}

// Send delivers msg to msg.To after applying fault-matrix rules (down, partition, drop, delay, pause).
func (t *MemTransport) Send(ctx context.Context, msg raft.Message) (raft.Message, error) {
	for {
		t.mu.RLock()
		if t.down[msg.From] || t.down[msg.To] {
			t.mu.RUnlock()
			return raft.Message{}, ErrNodeDown
		}
		if t.partitions[msg.From][msg.To] {
			t.mu.RUnlock()
			return raft.Message{}, ErrPartitioned
		}
		fromPause := t.paused[msg.From]
		toPause := t.paused[msg.To]
		link := [2]int{msg.From, msg.To}
		delay := t.delay[link]
		drop := t.dropRate[link]
		handler := t.handlers[msg.To]
		t.mu.RUnlock()

		// Wait out any pause on sender or receiver so callers experience realistic RPC timeouts.
		if fromPause != nil {
			select {
			case <-fromPause:
				continue
			case <-ctx.Done():
				return raft.Message{}, ctx.Err()
			}
		}
		if toPause != nil {
			select {
			case <-toPause:
				continue
			case <-ctx.Done():
				return raft.Message{}, ctx.Err()
			}
		}

		if drop > 0 {
			t.rngMu.Lock()
			roll := t.rng.Float64()
			t.rngMu.Unlock()
			if roll < drop {
				return raft.Message{}, ErrDropped
			}
		}

		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return raft.Message{}, ctx.Err()
			}
		}

		if handler == nil {
			return raft.Message{}, ErrNoHandler
		}
		return handler(ctx, msg)
	}
}
