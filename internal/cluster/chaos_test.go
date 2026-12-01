package cluster_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"testing"
	"time"

	"raft-lab/internal/cluster"
	"raft-lab/internal/events"
	"raft-lab/internal/raft"
)

type recordingSink struct {
	mu     sync.Mutex
	events []events.Event
}

func (r *recordingSink) Emit(ev events.Event) {
	r.mu.Lock()
	r.events = append(r.events, ev)
	r.mu.Unlock()
}

func (r *recordingSink) Snapshot() []events.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]events.Event, len(r.events))
	copy(out, r.events)
	return out
}

type sampledSnapshot struct {
	state          cluster.ClusterState
	committedSoFar map[uint64]raft.Entry
}

func TestChaos1000IterationsSafetyAndConvergence(t *testing.T) {
	const (
		nodeCount  = 5
		iterations = 1000
	)

	rec := &recordingSink{}
	c, err := cluster.New(cluster.Config{
		NodeCount:          nodeCount,
		DataDir:            t.TempDir(),
		ExtraSink:          rec,
		TickInterval:       2 * time.Millisecond,
		HeartbeatInterval:  5 * time.Millisecond,
		ElectionTimeoutMin: 15 * time.Millisecond,
		ElectionTimeoutMax: 35 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("cluster.New: %v", err)
	}
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("cluster.Start: %v", err)
	}
	defer c.Close()

	rng := rand.New(rand.NewSource(42))
	down := make([]bool, nodeCount)
	paused := make([]bool, nodeCount)
	var samples []sampledSnapshot

	snapshotCommitted := func() map[uint64]raft.Entry {
		committed := make(map[uint64]raft.Entry)
		for _, ev := range rec.Snapshot() {
			if ev.Type == "applied" && ev.Index > 0 {
				committed[ev.Index] = raft.Entry{
					Index:   ev.Index,
					Term:    ev.Term,
					Command: ev.Command,
				}
			}
		}
		return committed
	}

	for step := 0; step < iterations; step++ {
		roll := rng.Intn(100)
		switch {
		case roll < 35:
			// Client write attempt.
			cmd := fmt.Sprintf("SET k%d v%d", rng.Intn(25), step)
			subCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
			_, _ = c.Submit(subCtx, cmd)
			cancel()

		case roll < 55:
			// Random network partition or heal.
			if rng.Intn(3) == 0 {
				_ = c.Partition([][]int{{0, 1, 2, 3, 4}})
			} else {
				perm := rng.Perm(nodeCount)
				split := 1 + rng.Intn(nodeCount-1)
				_ = c.Partition([][]int{perm[:split], perm[split:]})
			}

		case roll < 70:
			// Kill a random live node (keep at least 1 alive so cluster keeps moving).
			live := make([]int, 0, nodeCount)
			for i := 0; i < nodeCount; i++ {
				if !down[i] {
					live = append(live, i)
				}
			}
			if len(live) > 1 {
				victim := live[rng.Intn(len(live))]
				if err := c.Kill(victim); err != nil {
					t.Fatalf("step %d Kill(%d): %v", step, victim, err)
				}
				down[victim] = true
				paused[victim] = false
			}

		case roll < 85:
			// Restart a random down node.
			var dead []int
			for i := 0; i < nodeCount; i++ {
				if down[i] {
					dead = append(dead, i)
				}
			}
			if len(dead) > 0 {
				target := dead[rng.Intn(len(dead))]
				if err := c.Restart(target); err != nil {
					t.Fatalf("step %d Restart(%d): %v", step, target, err)
				}
				down[target] = false
				paused[target] = false
			}

		default:
			// Toggle pause on a random live node.
			var live []int
			for i := 0; i < nodeCount; i++ {
				if !down[i] {
					live = append(live, i)
				}
			}
			if len(live) > 0 {
				target := live[rng.Intn(len(live))]
				nextPause := !paused[target]
				if err := c.Pause(target, nextPause); err == nil {
					paused[target] = nextPause
				}
			}
		}

		// Periodically sample state and pace slightly so elections/replications interleave.
		if step%25 == 0 {
			committed := snapshotCommitted()
			st := c.State(ctx)
			samples = append(samples, sampledSnapshot{
				state:          st,
				committedSoFar: committed,
			})
			time.Sleep(3 * time.Millisecond)
		}
	}

	// Heal everything and verify convergence.
	for i := 0; i < nodeCount; i++ {
		if down[i] {
			if err := c.Restart(i); err != nil {
				t.Fatalf("final Restart(%d): %v", i, err)
			}
		} else if paused[i] {
			if err := c.Pause(i, false); err != nil {
				t.Fatalf("final Unpause(%d): %v", i, err)
			}
		}
	}
	if err := c.Partition([][]int{{0, 1, 2, 3, 4}}); err != nil {
		t.Fatalf("final heal Partition: %v", err)
	}

	eventually(t, 5*time.Second, "final barrier command accepted after heal", func() bool {
		subCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, err := c.Submit(subCtx, "SET chaos_barrier done")
		var nle *raft.NotLeaderError
		if errors.As(err, &nle) {
			return false
		}
		return err == nil
	})

	var finalState cluster.ClusterState
	eventually(t, 5*time.Second, "all 5 nodes converge identically after heal", func() bool {
		st := c.State(ctx)
		if st.Leader < 0 || len(st.Nodes) != nodeCount {
			return false
		}
		base := st.Nodes[0]
		if base.Down || base.KV["chaos_barrier"] != "done" {
			return false
		}
		if base.CommitIndex == 0 || base.LastApplied != base.CommitIndex {
			return false
		}
		for _, n := range st.Nodes[1:] {
			if n.Down || n.CommitIndex != base.CommitIndex || n.LastApplied != base.LastApplied {
				return false
			}
			if !reflect.DeepEqual(n.Log, base.Log) || !reflect.DeepEqual(n.KV, base.KV) {
				return false
			}
		}
		finalState = st
		return true
	})

	// 1. Election Safety: <= 1 leader per term across entire event stream.
	allEvents := rec.Snapshot()
	leadersByTerm := make(map[uint64]int)
	for _, ev := range allEvents {
		if ev.Type != "leader_elected" {
			continue
		}
		if prev, exists := leadersByTerm[ev.Term]; exists && prev != ev.Node {
			t.Fatalf("election safety violated in term %d: leaders %d and %d", ev.Term, prev, ev.Node)
		}
		leadersByTerm[ev.Term] = ev.Node
	}

	// 2. State-Machine Safety: no two nodes applied different commands at the same index.
	appliedByIndex := make(map[uint64]string)
	for _, ev := range allEvents {
		if ev.Type != "applied" || ev.Index == 0 {
			continue
		}
		if prevCmd, exists := appliedByIndex[ev.Index]; exists && prevCmd != ev.Command {
			t.Fatalf("state-machine safety violated at index %d: %q vs %q", ev.Index, prevCmd, ev.Command)
		}
		appliedByIndex[ev.Index] = ev.Command
	}

	// 3. Log Matching & 4. Leader Completeness across all sampled states and final state.
	samples = append(samples, sampledSnapshot{
		state:          finalState,
		committedSoFar: snapshotCommitted(),
	})

	for si, sample := range samples {
		nodes := sample.state.Nodes
		for i := 0; i < len(nodes); i++ {
			for j := i + 1; j < len(nodes); j++ {
				assertLogMatching(t, si, nodes[i], nodes[j])
			}
		}
		for _, n := range nodes {
			if n.Role != "leader" {
				continue
			}
			for idx, committed := range sample.committedSoFar {
				pos := int(idx - 1)
				if pos < 0 || pos >= len(n.Log) {
					t.Fatalf("sample %d: leader %d missing committed index %d (log len %d)",
						si, n.ID, idx, len(n.Log))
				}
				got := n.Log[pos]
				if got.Index != committed.Index || got.Term != committed.Term || got.Command != committed.Command {
					t.Fatalf("sample %d: leader %d log[%d]=%+v, want committed %+v",
						si, n.ID, idx, got, committed)
				}
			}
		}
	}
}

func assertLogMatching(t *testing.T, sampleIdx int, a, b cluster.NodeState) {
	t.Helper()
	limit := len(a.Log)
	if len(b.Log) < limit {
		limit = len(b.Log)
	}
	for k := limit - 1; k >= 0; k-- {
		if a.Log[k].Term == b.Log[k].Term && a.Log[k].Index == b.Log[k].Index {
			if !reflect.DeepEqual(a.Log[:k+1], b.Log[:k+1]) {
				t.Fatalf("sample %d: log matching violated between node %d and %d up to index %d",
					sampleIdx, a.ID, b.ID, a.Log[k].Index)
			}
			return
		}
	}
}
