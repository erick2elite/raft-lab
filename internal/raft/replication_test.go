package raft_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"raft-lab/internal/events"
	"raft-lab/internal/raft"
	"raft-lab/internal/transport"
)

func TestAppendEntriesConflictTruncationAndSentinel(t *testing.T) {
	dir := t.TempDir()
	ss, err := raft.NewStateStore(dir)
	if err != nil {
		t.Fatalf("NewStateStore: %v", err)
	}
	if err := ss.Save(raft.PersistentState{CurrentTerm: 3}); err != nil {
		t.Fatalf("Save state: %v", err)
	}
	ls, err := raft.NewFileLogStore(dir)
	if err != nil {
		t.Fatalf("NewFileLogStore: %v", err)
	}
	if err := ls.Append([]raft.Entry{
		{Index: 1, Term: 1, Command: "SET a 1"},
		{Index: 2, Term: 2, Command: "SET wrong 1"},
		{Index: 3, Term: 2, Command: "SET wrong 2"},
	}); err != nil {
		t.Fatalf("seed log: %v", err)
	}

	tr := transport.NewMemTransport([]int{0, 1})
	n, err := raft.NewNode(raft.NodeConfig{
		ID:                 0,
		Peers:              []int{1},
		DataDir:            dir,
		Transport:          tr,
		TickInterval:       50 * time.Millisecond,
		HeartbeatInterval:  200 * time.Millisecond,
		ElectionTimeoutMin: 5 * time.Second,
		ElectionTimeoutMax: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go n.Run(ctx)

	// Mismatched PrevLogTerm must fail consistency check.
	resp, err := n.HandleRPC(ctx, raft.Message{
		From: 1, To: 0, Kind: raft.AppendEntries, Term: 3,
		Payload: raft.AppendEntriesArgs{
			Term:         3,
			LeaderID:     1,
			PrevLogIndex: 2,
			PrevLogTerm:  99,
		},
	})
	if err != nil {
		t.Fatalf("HandleRPC mismatch: %v", err)
	}
	if r := resp.Payload.(raft.AppendEntriesReply); r.Success {
		t.Fatalf("expected failure on mismatched PrevLogTerm, got success")
	}

	// Matching PrevLogIndex=1, Term=1 with conflicting entry at index 2 must truncate 2..3 and append new index 2.
	resp, err = n.HandleRPC(ctx, raft.Message{
		From: 1, To: 0, Kind: raft.AppendEntries, Term: 3,
		Payload: raft.AppendEntriesArgs{
			Term:         3,
			LeaderID:     1,
			PrevLogIndex: 1,
			PrevLogTerm:  1,
			Entries:      []raft.Entry{{Index: 2, Term: 3, Command: "SET right 2"}},
		},
	})
	if err != nil {
		t.Fatalf("HandleRPC conflict overwrite: %v", err)
	}
	if r := resp.Payload.(raft.AppendEntriesReply); !r.Success || r.MatchIndex != 2 {
		t.Fatalf("expected Success=true MatchIndex=2, got %+v", r)
	}

	// Verify disk durability before ack.
	reopened, err := raft.NewFileLogStore(dir)
	if err != nil {
		t.Fatalf("reopen FileLogStore: %v", err)
	}
	got := reopened.Slice(1, 10)
	if len(got) != 2 || got[1].Term != 3 || got[1].Command != "SET right 2" {
		t.Fatalf("unexpected durable log after truncation: %+v", got)
	}

	// Duplicate RPC for index 1 (PrevLogIndex=0 sentinel) must NOT truncate existing index 2.
	resp, err = n.HandleRPC(ctx, raft.Message{
		From: 1, To: 0, Kind: raft.AppendEntries, Term: 3,
		Payload: raft.AppendEntriesArgs{
			Term:         3,
			LeaderID:     1,
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			Entries:      []raft.Entry{{Index: 1, Term: 1, Command: "SET a 1"}},
		},
	})
	if err != nil {
		t.Fatalf("HandleRPC sentinel duplicate: %v", err)
	}
	if r := resp.Payload.(raft.AppendEntriesReply); !r.Success {
		t.Fatalf("expected PrevLogIndex=0 sentinel RPC to succeed")
	}
	snap, err := n.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(snap.Log) != 2 || snap.Log[1].Command != "SET right 2" {
		t.Fatalf("duplicate prefix RPC must not erase newer matching suffix; got %+v", snap.Log)
	}
}

func TestCommitRuleIgnoresOldTermMajority(t *testing.T) {
	ids := []int{0, 1, 2}
	tr := transport.NewMemTransport(ids)

	dirs := map[int]string{0: t.TempDir(), 1: t.TempDir(), 2: t.TempDir()}

	// Seed node 0 with an uncommitted entry from old term 2; nodes 1 & 2 only have term 1.
	seedNode := func(id int, term uint64, entries []raft.Entry) {
		ss, err := raft.NewStateStore(dirs[id])
		if err != nil {
			t.Fatalf("NewStateStore %d: %v", id, err)
		}
		if err := ss.Save(raft.PersistentState{CurrentTerm: term}); err != nil {
			t.Fatalf("Save %d: %v", id, err)
		}
		ls, err := raft.NewFileLogStore(dirs[id])
		if err != nil {
			t.Fatalf("NewFileLogStore %d: %v", id, err)
		}
		if err := ls.Append(entries); err != nil {
			t.Fatalf("Append %d: %v", id, err)
		}
	}

	seedNode(0, 2, []raft.Entry{
		{Index: 1, Term: 1, Command: "SET a 1"},
		{Index: 2, Term: 2, Command: "SET b 2"},
	})
	seedNode(1, 2, []raft.Entry{
		{Index: 1, Term: 1, Command: "SET a 1"},
	})
	seedNode(2, 2, []raft.Entry{
		{Index: 1, Term: 1, Command: "SET a 1"},
	})

	// Keep node 2 down so only {0, 1} run; only node 0 has LastLogTerm=2 so only node 0 can win.
	tr.SetDown(2, true)

	nodes := make(map[int]*raft.Node)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for _, id := range []int{0, 1} {
		var peers []int
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n, err := raft.NewNode(raft.NodeConfig{
			ID:                 id,
			Peers:              peers,
			DataDir:            dirs[id],
			Transport:          tr,
			TickInterval:       2 * time.Millisecond,
			HeartbeatInterval:  5 * time.Millisecond,
			ElectionTimeoutMin: 20 * time.Millisecond,
			ElectionTimeoutMax: 45 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewNode %d: %v", id, err)
		}
		tr.Register(id, n.HandleRPC)
		nodes[id] = n
		go n.Run(ctx)
	}

	// Wait until node 0 is leader in term >= 3 and node 1 has replicated the old-term entry at index 2.
	eventually(t, 2*time.Second, "node 0 leader and node 1 replicates entry 2", func() bool {
		s0, err0 := nodes[0].Snapshot(ctx)
		s1, err1 := nodes[1].Snapshot(ctx)
		if err0 != nil || err1 != nil {
			return false
		}
		return s0.Role == raft.Leader && s0.Term >= 3 && len(s1.Log) == 2
	})

	// Crucial assertion (§4.6): entry 2 (Term 2) is on a majority {0,1} while leader is in Term >= 3,
	// so CommitIndex MUST still be 0 until a current-term entry lands after it.
	s0, err := nodes[0].Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot 0: %v", err)
	}
	if s0.CommitIndex != 0 {
		t.Fatalf("CommitIndex = %d before current-term entry, want 0 (must not commit prior-term entry by count)", s0.CommitIndex)
	}

	// Now append a current-term entry; committing index 3 must sweep entries 1..3 into KV.
	res, err := nodes[0].Submit(ctx, "SET c 3")
	if err != nil {
		t.Fatalf("Submit SET c 3: %v", err)
	}
	if res.Index != 3 {
		t.Fatalf("Submit returned index %d, want 3", res.Index)
	}

	eventually(t, 2*time.Second, "current-term entry commits prior entries too", func() bool {
		s0, err0 := nodes[0].Snapshot(ctx)
		s1, err1 := nodes[1].Snapshot(ctx)
		if err0 != nil || err1 != nil {
			return false
		}
		want := map[string]string{"a": "1", "b": "2", "c": "3"}
		return s0.CommitIndex == 3 && s1.CommitIndex == 3 &&
			reflect.DeepEqual(s0.KV, want) && reflect.DeepEqual(s1.KV, want)
	})
}

func TestFiftyCommandsConvergeAndNonLeaderRedirects(t *testing.T) {
	ids := []int{0, 1, 2}
	tr := transport.NewMemTransport(ids)
	bus := events.NewBus(2000)

	nodes := make(map[int]*raft.Node, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for _, id := range ids {
		var peers []int
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n, err := raft.NewNode(raft.NodeConfig{
			ID:                 id,
			Peers:              peers,
			DataDir:            t.TempDir(),
			Transport:          tr,
			Events:             bus,
			TickInterval:       2 * time.Millisecond,
			HeartbeatInterval:  5 * time.Millisecond,
			ElectionTimeoutMin: 20 * time.Millisecond,
			ElectionTimeoutMax: 45 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewNode %d: %v", id, err)
		}
		tr.Register(id, n.HandleRPC)
		nodes[id] = n
		go n.Run(ctx)
	}

	var leaderID int
	eventually(t, 2*time.Second, "cluster elects initial leader and followers learn leader", func() bool {
		foundLeader := -1
		for _, id := range ids {
			snap, err := nodes[id].Snapshot(ctx)
			if err != nil {
				return false
			}
			if snap.Role == raft.Leader {
				foundLeader = id
			}
		}
		if foundLeader < 0 {
			return false
		}
		for _, id := range ids {
			snap, err := nodes[id].Snapshot(ctx)
			if err != nil || snap.Leader != foundLeader {
				return false
			}
		}
		leaderID = foundLeader
		return true
	})

	followerID := (leaderID + 1) % 3
	_, err := nodes[followerID].Submit(ctx, "SET reject me")
	var notLeader *raft.NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("expected *raft.NotLeaderError from follower, got %v", err)
	}
	if notLeader.Leader != leaderID {
		t.Fatalf("NotLeaderError.Leader = %d, want %d", notLeader.Leader, leaderID)
	}

	const total = 50
	wantKV := make(map[string]string, total)
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("k%d", i)
		val := fmt.Sprintf("v%d", i)
		wantKV[key] = val
		cmd := fmt.Sprintf("SET %s %s", key, val)

		res, err := nodes[leaderID].Submit(ctx, cmd)
		if err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
		if res.Index != uint64(i+1) {
			t.Fatalf("Submit %d index = %d, want %d", i, res.Index, i+1)
		}
	}

	eventually(t, 3*time.Second, "all 3 nodes converge on 50 KV entries", func() bool {
		for _, id := range ids {
			snap, err := nodes[id].Snapshot(ctx)
			if err != nil {
				return false
			}
			if snap.CommitIndex != total || snap.LastApplied != total {
				return false
			}
			if !reflect.DeepEqual(snap.KV, wantKV) {
				return false
			}
		}
		return true
	})

	evs := bus.All()
	seen := make(map[string]bool)
	for _, ev := range evs {
		seen[ev.Type] = true
	}
	for _, typ := range []string{"append_entries", "append_response", "log_append", "commit", "applied"} {
		if !seen[typ] {
			t.Fatalf("expected event %q to be emitted during replication", typ)
		}
	}
}
