package events

import (
	"encoding/json"
	"sync"
	"time"
)

const DefaultBufferSize = 2000

// Event represents a single observable Raft or orchestrator protocol boundary.
type Event struct {
	Seq     uint64          `json:"seq"`
	Time    time.Time       `json:"time"`
	Node    int             `json:"node"`
	Type    string          `json:"type"`
	Term    uint64          `json:"term"`
	From    *int            `json:"from,omitempty"`
	To      *int            `json:"to,omitempty"`
	Index   uint64          `json:"index,omitempty"`
	Command string          `json:"command,omitempty"`
	Detail  json.RawMessage `json:"detail,omitempty"`
}

// Peer boxes a node ID so node 0 is serialized as 0 rather than omitted by omitempty.
func Peer(id int) *int { return &id }

// EventSink receives protocol events emitted by Raft nodes and the orchestrator.
type EventSink interface {
	Emit(ev Event)
}

// NopSink discards events (useful in focused unit tests).
type NopSink struct{}

func (NopSink) Emit(Event) {}

// Bus fans out monotonic-seq events to subscribers and retains a bounded ring buffer for replay.
type Bus struct {
	mu     sync.RWMutex
	next   uint64
	ring   []Event
	cap    int
	head   int
	count  int
	subs   map[uint64]chan Event
	nextID uint64
}

// NewBus creates an event bus retaining up to capacity events (defaults to DefaultBufferSize).
func NewBus(capacity int) *Bus {
	if capacity <= 0 {
		capacity = DefaultBufferSize
	}
	return &Bus{
		next: 1,
		ring: make([]Event, capacity),
		cap:  capacity,
		subs: make(map[uint64]chan Event),
	}
}

// Emit assigns a monotonic sequence number and timestamp if unset, stores the event,
// and performs a non-blocking send to all active subscribers.
func (b *Bus) Emit(ev Event) {
	b.mu.Lock()
	ev.Seq = b.next
	b.next++
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}

	idx := (b.head + b.count) % b.cap
	if b.count < b.cap {
		b.ring[idx] = ev
		b.count++
	} else {
		b.ring[b.head] = ev
		b.head = (b.head + 1) % b.cap
	}

	for _, ch := range b.subs {
		// Non-blocking fan-out so slow WebSocket clients never stall Raft nodes.
		select {
		case ch <- ev:
		default:
		}
	}
	b.mu.Unlock()
}

// Tail returns up to the last n buffered events in ascending sequence order.
func (b *Bus) Tail(n int) []Event {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if n <= 0 || b.count == 0 {
		return nil
	}
	if n > b.count {
		n = b.count
	}
	out := make([]Event, n)
	start := (b.head + (b.count - n)) % b.cap
	for i := 0; i < n; i++ {
		out[i] = b.ring[(start+i)%b.cap]
	}
	return out
}

// All returns all currently buffered events in ascending sequence order.
func (b *Bus) All() []Event {
	return b.Tail(b.cap)
}

// Subscribe registers a buffered live event channel and returns an unsubscribe function.
func (b *Bus) Subscribe(bufSize int) (<-chan Event, func()) {
	if bufSize <= 0 {
		bufSize = 256
	}
	ch := make(chan Event, bufSize)

	b.mu.Lock()
	id := b.nextID
	b.nextID++
	b.subs[id] = ch
	b.mu.Unlock()

	unsub := func() {
		b.mu.Lock()
		if c, ok := b.subs[id]; ok {
			delete(b.subs, id)
			close(c)
		}
		b.mu.Unlock()
	}
	return ch, unsub
}
