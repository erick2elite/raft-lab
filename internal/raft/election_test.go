package raft_test

import (
	"context"
	"testing"
	"time"

	"raft-lab/internal/events"
	"raft-lab/internal/raft"
	"raft-lab/internal/transport"
)

func eventually(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func intPtr(v int) *int { return &v }

func TestRequestVoteRules(t *testing.T) {
	cases := []struct {
		name            string
		initialTerm     uint64
		initialVotedFor *int
		receiverEntries []raft.Entry
		args            raft.RequestVoteArgs
		wantGranted     bool
		wantTerm        uint64
		wantVotedFor    *int
	}{
		{
			name:        "stale term rejected",
			initialTerm: 3,
			args: raft.RequestVoteArgs{
				Term:        2,
				CandidateID: 1,
			},
			wantGranted:  false,
			wantTerm:     3,
			wantVotedFor: nil,
		},
		{
			name:            "already voted for another candidate in same term",
			initialTerm:     3,
			initialVotedFor: intPtr(2),
			args: raft.RequestVoteArgs{
				Term:        3,
				CandidateID: 1,
			},
			wantGranted:  false,
			wantTerm:     3,
			wantVotedFor: intPtr(2),
		},
		{
			name:            "already voted for same candidate in same term (idempotent)",
			initialTerm:     3,
			initialVotedFor: intPtr(1),
			args: raft.RequestVoteArgs{
				Term:        3,
				CandidateID: 1,
			},
			wantGranted:  true,
			wantTerm:     3,
			wantVotedFor: intPtr(1),
		},
		{
			name:        "candidate log has lower last term",
			initialTerm: 3,
			receiverEntries: []raft.Entry{
				{Index: 1, Term: 2, Command: "SET a 1"},
			},
			args: raft.RequestVoteArgs{
				Term:         4,
				CandidateID:  1,
				LastLogIndex: 5,
				LastLogTerm:  1,
			},
			wantGranted:  false,
			wantTerm:     4,
			wantVotedFor: nil,
		},
		{
			name:        "equal last term but candidate log shorter",
			initialTerm: 3,
			receiverEntries: []raft.Entry{
				{Index: 1, Term: 2, Command: "SET a 1"},
				{Index: 2, Term: 2, Command: "SET b 2"},
			},
			args: raft.RequestVoteArgs{
				Term:         4,
				CandidateID:  1,
				LastLogIndex: 1,
				LastLogTerm:  2,
			},
			wantGranted:  false,
			wantTerm:     4,
			wantVotedFor: nil,
		},
		{
			name:        "equal last term and equal last index granted",
			initialTerm: 3,
			receiverEntries: []raft.Entry{
				{Index: 1, Term: 2, Command: "SET a 1"},
				{Index: 2, Term: 2, Command: "SET b 2"},
			},
			args: raft.RequestVoteArgs{
				Term:         4,
				CandidateID:  1,
				LastLogIndex: 2,
				LastLogTerm:  2,
			},
			wantGranted:  true,
			wantTerm:     4,
			wantVotedFor: intPtr(1),
		},
		{
			name:        "higher last term wins even with shorter log",
			initialTerm: 3,
			receiverEntries: []raft.Entry{
				{Index: 1, Term: 1, Command: "SET a 1"},
				{Index: 2, Term: 1, Command: "SET b 2"},
				{Index: 3, Term: 1, Command: "SET c 3"},
			},
			args: raft.RequestVoteArgs{
				Term:         4,
				CandidateID:  1,
				LastLogIndex: 1,
				LastLogTerm:  2,
			},
			wantGranted:  true,
			wantTerm:     4,
			wantVotedFor: intPtr(1),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ss, err := raft.NewStateStore(dir)
			if err != nil {
				t.Fatalf("NewStateStore: %v", err)
			}
			if err := ss.Save(raft.PersistentState{
				CurrentTerm: tc.initialTerm,
				VotedFor:    tc.initialVotedFor,
			}); err != nil {
				t.Fatalf("seed StateStore: %v", err)
			}
			ls, err := raft.NewFileLogStore(dir)
			if err != nil {
				t.Fatalf("NewFileLogStore: %v", err)
			}
			if err := ls.Append(tc.receiverEntries); err != nil {
				t.Fatalf("seed FileLogStore: %v", err)
			}

			tr := transport.NewMemTransport([]int{0, 1})
			node, err := raft.NewNode(raft.NodeConfig{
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
			go node.Run(ctx)

			resp, err := node.HandleRPC(ctx, raft.Message{
				From:    tc.args.CandidateID,
				To:      0,
				Kind:    raft.RequestVote,
				Term:    tc.args.Term,
				Payload: tc.args,
			})
			if err != nil {
				t.Fatalf("HandleRPC: %v", err)
			}
			reply, ok := resp.Payload.(raft.RequestVoteReply)
			if !ok {
				t.Fatalf("expected RequestVoteReply, got %T", resp.Payload)
			}
			if reply.VoteGranted != tc.wantGranted || reply.Term != tc.wantTerm {
				t.Fatalf("got reply (%v, term=%d), want (%v, term=%d)",
					reply.VoteGranted, reply.Term, tc.wantGranted, tc.wantTerm)
			}

			// Persistence-before-ack: meta.json on disk must already reflect updated state.
			persisted, err := ss.Load()
			if err != nil {
				t.Fatalf("StateStore.Load: %v", err)
			}
			if persisted.CurrentTerm != tc.wantTerm {
				t.Fatalf("persisted term = %d, want %d", persisted.CurrentTerm, tc.wantTerm)
			}
			if (persisted.VotedFor == nil) != (tc.wantVotedFor == nil) ||
				(persisted.VotedFor != nil && *persisted.VotedFor != *tc.wantVotedFor) {
				t.Fatalf("persisted votedFor = %v, want %v", persisted.VotedFor, tc.wantVotedFor)
			}
		})
	}
}

func TestThreeNodeElectionAndFailover(t *testing.T) {
	ids := []int{0, 1, 2}
	tr := transport.NewMemTransport(ids)
	bus := events.NewBus(500)

	type runningNode struct {
		node   *raft.Node
		dir    string
		cancel context.CancelFunc
	}
	cluster := make(map[int]*runningNode, 3)

	startNode := func(id int, dir string) {
		var peers []int
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n, err := raft.NewNode(raft.NodeConfig{
			ID:                 id,
			Peers:              peers,
			DataDir:            dir,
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
		ctx, cancel := context.WithCancel(context.Background())
		cluster[id] = &runningNode{node: n, dir: dir, cancel: cancel}
		go n.Run(ctx)
	}

	for _, id := range ids {
		startNode(id, t.TempDir())
	}
	defer func() {
		for _, rn := range cluster {
			rn.cancel()
		}
	}()

	findLeader := func(alive []int) (int, uint64, bool) {
		leaders := 0
		leaderID := -1
		var leaderTerm uint64
		for _, id := range alive {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			snap, err := cluster[id].node.Snapshot(ctx)
			cancel()
			if err != nil {
				continue
			}
			if snap.Role == raft.Leader {
				leaders++
				leaderID = id
				leaderTerm = snap.Term
			}
		}
		return leaderID, leaderTerm, leaders == 1
	}

	var firstLeader int
	var firstTerm uint64
	eventually(t, 2*time.Second, "initial leader elected", func() bool {
		id, term, ok := findLeader(ids)
		if ok {
			firstLeader = id
			firstTerm = term
		}
		return ok
	})

	// Kill the elected leader.
	tr.SetDown(firstLeader, true)
	tr.Unregister(firstLeader)
	cluster[firstLeader].cancel()

	var survivors []int
	for _, id := range ids {
		if id != firstLeader {
			survivors = append(survivors, id)
		}
	}

	var secondLeader int
	var secondTerm uint64
	eventually(t, 2*time.Second, "new leader elected after leader kill", func() bool {
		id, term, ok := findLeader(survivors)
		if ok && term > firstTerm {
			secondLeader = id
			secondTerm = term
			return true
		}
		return false
	})

	if secondLeader == firstLeader {
		t.Fatalf("dead node %d cannot remain leader", firstLeader)
	}

	// Revive the killed leader from its persisted DataDir; it must step down / stay Follower.
	tr.SetDown(firstLeader, false)
	startNode(firstLeader, cluster[firstLeader].dir)

	eventually(t, 2*time.Second, "restarted node rejoins as follower in current term", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		snap, err := cluster[firstLeader].node.Snapshot(ctx)
		cancel()
		if err != nil {
			return false
		}
		return snap.Role == raft.Follower && snap.Term >= secondTerm
	})

	// Verify protocol-boundary events were emitted.
	evs := bus.All()
	hasType := func(typ string) bool {
		for _, ev := range evs {
			if ev.Type == typ {
				return true
			}
		}
		return false
	}
	for _, wantType := range []string{"state_change", "election_start", "vote_request", "vote_response", "leader_elected", "heartbeat"} {
		if !hasType(wantType) {
			t.Fatalf("expected event type %q to be emitted during election", wantType)
		}
	}
}
