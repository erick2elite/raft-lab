package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"raft-lab/internal/events"
	"raft-lab/internal/raft"
	"raft-lab/internal/transport"
)

var (
	ErrUnknownNode = errors.New("cluster: unknown node id")
	ErrNoLiveNodes = errors.New("cluster: no live nodes available")
)

// Config configures an in-process Raft cluster orchestrator.
type Config struct {
	NodeCount          int
	DataDir            string
	Bus                *events.Bus
	ExtraSink          events.EventSink
	TickInterval       time.Duration
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	Logger             *slog.Logger
}

// NodeState is the JSON representation of a node returned by GET /api/state.
type NodeState struct {
	ID          int               `json:"id"`
	Role        string            `json:"role"`
	Term        uint64            `json:"term"`
	CommitIndex uint64            `json:"commit_index"`
	LastApplied uint64            `json:"last_applied"`
	Down        bool              `json:"down"`
	Paused      bool              `json:"paused"`
	Log         []raft.Entry      `json:"log"`
	KV          map[string]string `json:"kv"`
}

// ClusterState is the ground-truth snapshot returned by GET /api/state.
type ClusterState struct {
	Nodes      []NodeState `json:"nodes"`
	Leader     int         `json:"leader"`
	Partitions [][]int     `json:"partitions"`
	Uptime     string      `json:"uptime"`
}

type nodeSlot struct {
	id       int
	dir      string
	node     *raft.Node
	cancel   context.CancelFunc
	done     chan struct{}
	down     bool
	paused   bool
	lastSnap raft.NodeSnapshot
}

// Cluster owns the Raft nodes, in-process transport fault matrix, and event bus.
type Cluster struct {
	cfg        Config
	ids        []int
	transport  *transport.MemTransport
	bus        *events.Bus
	sink       events.EventSink
	startedAt  time.Time
	rootCtx    context.Context
	rootCancel context.CancelFunc

	mu         sync.Mutex
	slots      map[int]*nodeSlot
	leaderID   int
	leaderTerm uint64
	started    bool
	closed     bool
}

type orchestratorSink struct {
	cluster *Cluster
	bus     *events.Bus
	extra   events.EventSink
}

func (s *orchestratorSink) Emit(ev events.Event) {
	if ev.Type == "leader_elected" {
		s.cluster.recordLeaderElected(ev.Node, ev.Term)
	}
	s.bus.Emit(ev)
	if s.extra != nil {
		s.extra.Emit(ev)
	}
}

// New constructs a Cluster orchestrator without starting node goroutines yet.
func New(cfg Config) (*Cluster, error) {
	if cfg.NodeCount < 1 {
		cfg.NodeCount = 5
	}
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("cluster: DataDir is required")
	}
	if cfg.Bus == nil {
		cfg.Bus = events.NewBus(events.DefaultBufferSize)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	ids := make([]int, cfg.NodeCount)
	for i := 0; i < cfg.NodeCount; i++ {
		ids[i] = i
	}

	c := &Cluster{
		cfg:       cfg,
		ids:       ids,
		transport: transport.NewMemTransport(ids),
		bus:       cfg.Bus,
		slots:     make(map[int]*nodeSlot, cfg.NodeCount),
		leaderID:  -1,
	}
	c.sink = &orchestratorSink{
		cluster: c,
		bus:     c.bus,
		extra:   cfg.ExtraSink,
	}

	for _, id := range ids {
		c.slots[id] = &nodeSlot{
			id:  id,
			dir: filepath.Join(cfg.DataDir, fmt.Sprintf("node-%d", id)),
			lastSnap: raft.NodeSnapshot{
				ID:     id,
				Role:   raft.Follower,
				Leader: -1,
				KV:     map[string]string{},
			},
		}
	}
	return c, nil
}

func (c *Cluster) recordLeaderElected(id int, term uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if term >= c.leaderTerm {
		c.leaderTerm = term
		c.leaderID = id
	}
}

// Bus returns the cluster's event bus.
func (c *Cluster) Bus() *events.Bus {
	return c.bus
}

// Transport returns the underlying MemTransport for inspection or advanced testing.
func (c *Cluster) Transport() *transport.MemTransport {
	return c.transport
}

// Start boots all cluster nodes and runs them until ctx is cancelled or Close is called.
func (c *Cluster) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return fmt.Errorf("cluster already started")
	}
	c.started = true
	c.startedAt = time.Now()
	c.rootCtx, c.rootCancel = context.WithCancel(ctx)
	c.mu.Unlock()

	for _, id := range c.ids {
		if err := c.startSlot(id); err != nil {
			c.Close()
			return err
		}
	}
	return nil
}

func (c *Cluster) startSlot(id int) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return fmt.Errorf("cluster closed")
	}
	slot := c.slots[id]
	dir := slot.dir
	rootCtx := c.rootCtx
	c.mu.Unlock()

	peers := make([]int, 0, len(c.ids)-1)
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}

	node, err := raft.NewNode(raft.NodeConfig{
		ID:                 id,
		Peers:              peers,
		DataDir:            dir,
		Transport:          c.transport,
		Events:             c.sink,
		TickInterval:       c.cfg.TickInterval,
		HeartbeatInterval:  c.cfg.HeartbeatInterval,
		ElectionTimeoutMin: c.cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: c.cfg.ElectionTimeoutMax,
		Logger:             c.cfg.Logger,
	})
	if err != nil {
		return err
	}

	nodeCtx, cancel := context.WithCancel(rootCtx)
	done := make(chan struct{})

	c.transport.SetDown(id, false)
	c.transport.Pause(id, false)
	c.transport.Register(id, node.HandleRPC)

	c.mu.Lock()
	slot.node = node
	slot.cancel = cancel
	slot.done = done
	slot.down = false
	slot.paused = false
	c.mu.Unlock()

	go func() {
		defer close(done)
		node.Run(nodeCtx)
	}()

	return nil
}

// Close stops all running nodes and waits for their goroutines to exit cleanly.
func (c *Cluster) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	if c.rootCancel != nil {
		c.rootCancel()
	}
	var waits []chan struct{}
	for _, id := range c.ids {
		if slot := c.slots[id]; slot.done != nil {
			waits = append(waits, slot.done)
		}
	}
	c.mu.Unlock()

	for _, ch := range waits {
		<-ch
	}
}

// Kill simulates a hard crash of node id, waiting for its goroutine to exit so storage stays consistent.
func (c *Cluster) Kill(id int) error {
	c.mu.Lock()
	slot, ok := c.slots[id]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("%w: %d", ErrUnknownNode, id)
	}
	if slot.down {
		c.mu.Unlock()
		return nil
	}
	node := slot.node
	cancel := slot.cancel
	done := slot.done
	if c.leaderID == id {
		c.leaderID = -1
	}
	c.mu.Unlock()

	// Capture snapshot before stopping so GET /api/state retains last visible log/KV while down.
	if node != nil {
		snapCtx, snapCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		if snap, err := node.Snapshot(snapCtx); err == nil {
			c.mu.Lock()
			slot.lastSnap = snap
			c.mu.Unlock()
		}
		snapCancel()
	}

	c.transport.SetDown(id, true)
	c.transport.Pause(id, false)
	c.transport.Unregister(id)
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}

	c.mu.Lock()
	slot.down = true
	slot.paused = false
	slot.node = nil
	slot.cancel = nil
	slot.done = nil
	term := slot.lastSnap.Term
	c.mu.Unlock()

	c.sink.Emit(events.Event{
		Node: id,
		Type: "node_down",
		Term: term,
	})
	return nil
}

// Restart boots a previously killed node from its persisted data directory.
func (c *Cluster) Restart(id int) error {
	c.mu.Lock()
	slot, ok := c.slots[id]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("%w: %d", ErrUnknownNode, id)
	}
	if !slot.down {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	if err := c.startSlot(id); err != nil {
		return err
	}

	snapCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	var term uint64
	if snap, err := c.nodeSnapshot(snapCtx, id); err == nil {
		term = snap.Term
	}
	c.sink.Emit(events.Event{
		Node: id,
		Type: "node_up",
		Term: term,
	})
	return nil
}

// Pause freezes or unfreezes a live node (reachable on network, not processing ticks/RPCs).
func (c *Cluster) Pause(id int, paused bool) error {
	c.mu.Lock()
	slot, ok := c.slots[id]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("%w: %d", ErrUnknownNode, id)
	}
	if slot.down {
		c.mu.Unlock()
		return fmt.Errorf("node %d is down", id)
	}
	node := slot.node
	slot.paused = paused
	c.mu.Unlock()

	c.transport.Pause(id, paused)
	if node != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if err := node.SetPaused(ctx, paused); err != nil && !errors.Is(err, raft.ErrNodeStopped) {
			return err
		}
	}
	return nil
}

// Partition applies a bidirectional network partition (a single group heals all links).
func (c *Cluster) Partition(groups [][]int) error {
	if err := c.transport.SetPartition(groups); err != nil {
		return err
	}
	detail, _ := json.Marshal(struct {
		Groups [][]int `json:"groups"`
	}{Groups: groups})
	c.sink.Emit(events.Event{
		Node:   -1,
		Type:   "partition_change",
		Detail: detail,
	})
	return nil
}

// Submit sends a client command to the tracked leader without retrying on redirect (§4.8).
func (c *Cluster) Submit(ctx context.Context, command string) (raft.SubmitResult, error) {
	c.mu.Lock()
	targetID := c.leaderID
	var targetNode *raft.Node
	if targetID >= 0 {
		if slot, ok := c.slots[targetID]; ok && !slot.down {
			targetNode = slot.node
		}
	}
	if targetNode == nil {
		for _, id := range c.ids {
			if slot := c.slots[id]; !slot.down && slot.node != nil {
				targetNode = slot.node
				break
			}
		}
	}
	c.mu.Unlock()

	if targetNode == nil {
		return raft.SubmitResult{}, ErrNoLiveNodes
	}
	return targetNode.Submit(ctx, command)
}

// SubmitTo sends a client command directly to node id without retrying on redirect.
func (c *Cluster) SubmitTo(ctx context.Context, id int, command string) (raft.SubmitResult, error) {
	c.mu.Lock()
	slot, ok := c.slots[id]
	if !ok {
		c.mu.Unlock()
		return raft.SubmitResult{}, fmt.Errorf("%w: %d", ErrUnknownNode, id)
	}
	if slot.down || slot.node == nil {
		c.mu.Unlock()
		return raft.SubmitResult{}, fmt.Errorf("node %d is down", id)
	}
	node := slot.node
	c.mu.Unlock()

	return node.Submit(ctx, command)
}

// State captures a ground-truth snapshot across all cluster nodes for GET /api/state.
func (c *Cluster) State(ctx context.Context) ClusterState {
	c.mu.Lock()
	snapshotRefs := make([]nodeSlot, len(c.ids))
	for i, id := range c.ids {
		snapshotRefs[i] = *c.slots[id]
	}
	uptime := time.Since(c.startedAt).Round(time.Millisecond).String()
	c.mu.Unlock()

	nodes := make([]NodeState, 0, len(c.ids))
	leader := -1
	var leaderTerm uint64

	for _, ref := range snapshotRefs {
		snap := ref.lastSnap
		if !ref.down && ref.node != nil {
			sCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
			if liveSnap, err := ref.node.Snapshot(sCtx); err == nil {
				snap = liveSnap
			}
			cancel()
		}
		role := snap.Role.String()
		if ref.down {
			role = "down"
		} else if snap.Role == raft.Leader && snap.Term >= leaderTerm {
			leader = snap.ID
			leaderTerm = snap.Term
		}
		kv := snap.KV
		if kv == nil {
			kv = map[string]string{}
		}
		logEntries := snap.Log
		if logEntries == nil {
			logEntries = []raft.Entry{}
		}
		nodes = append(nodes, NodeState{
			ID:          ref.id,
			Role:        role,
			Term:        snap.Term,
			CommitIndex: snap.CommitIndex,
			LastApplied: snap.LastApplied,
			Down:        ref.down,
			Paused:      ref.paused,
			Log:         logEntries,
			KV:          kv,
		})
	}

	return ClusterState{
		Nodes:      nodes,
		Leader:     leader,
		Partitions: c.transport.Partitions(),
		Uptime:     uptime,
	}
}

func (c *Cluster) nodeSnapshot(ctx context.Context, id int) (raft.NodeSnapshot, error) {
	c.mu.Lock()
	slot, ok := c.slots[id]
	var node *raft.Node
	if ok {
		node = slot.node
	}
	c.mu.Unlock()
	if node == nil {
		return raft.NodeSnapshot{}, raft.ErrNodeStopped
	}
	return node.Snapshot(ctx)
}
