package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"raft-lab/internal/raft"
)

func echoHandler(_ context.Context, msg raft.Message) (raft.Message, error) {
	return raft.Message{
		From: msg.To,
		To:   msg.From,
		Kind: raft.RequestVoteResp,
		Term: msg.Term,
	}, nil
}

func TestMemTransportSetPartitionValidation(t *testing.T) {
	tr := NewMemTransport([]int{0, 1, 2})

	invalidCases := []struct {
		name   string
		groups [][]int
	}{
		{"empty", nil},
		{"missing node", [][]int{{0, 1}}},
		{"duplicate node", [][]int{{0, 1}, {1, 2}}},
		{"unknown node", [][]int{{0, 1}, {2, 3}}},
		{"empty group", [][]int{{0, 1, 2}, {}}},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tr.SetPartition(tc.groups); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestMemTransportPartitionAndHeal(t *testing.T) {
	tr := NewMemTransport([]int{0, 1, 2})
	for _, id := range []int{0, 1, 2} {
		tr.Register(id, echoHandler)
	}

	// Partition {0} | {1, 2}
	if err := tr.SetPartition([][]int{{0}, {1, 2}}); err != nil {
		t.Fatalf("SetPartition: %v", err)
	}

	ctx := context.Background()
	// Cross-partition blocked in both directions.
	if _, err := tr.Send(ctx, raft.Message{From: 0, To: 1, Kind: raft.RequestVote, Term: 1}); !errors.Is(err, ErrPartitioned) {
		t.Fatalf("0->1 expected ErrPartitioned, got %v", err)
	}
	if _, err := tr.Send(ctx, raft.Message{From: 1, To: 0, Kind: raft.RequestVote, Term: 1}); !errors.Is(err, ErrPartitioned) {
		t.Fatalf("1->0 expected ErrPartitioned, got %v", err)
	}

	// Same-partition succeeds.
	resp, err := tr.Send(ctx, raft.Message{From: 1, To: 2, Kind: raft.RequestVote, Term: 1})
	if err != nil {
		t.Fatalf("1->2 expected success, got %v", err)
	}
	if resp.From != 2 || resp.To != 1 {
		t.Fatalf("unexpected response routing: %+v", resp)
	}

	// Heal with a single group.
	if err := tr.SetPartition([][]int{{0, 1, 2}}); err != nil {
		t.Fatalf("heal SetPartition: %v", err)
	}
	if _, err := tr.Send(ctx, raft.Message{From: 0, To: 1, Kind: raft.RequestVote, Term: 1}); err != nil {
		t.Fatalf("0->1 after heal expected success, got %v", err)
	}
}

func TestMemTransportDownAndPause(t *testing.T) {
	tr := NewMemTransport([]int{0, 1})
	tr.Register(0, echoHandler)
	tr.Register(1, echoHandler)

	tr.SetDown(1, true)
	if _, err := tr.Send(context.Background(), raft.Message{From: 0, To: 1, Kind: raft.RequestVote}); !errors.Is(err, ErrNodeDown) {
		t.Fatalf("expected ErrNodeDown when target down, got %v", err)
	}

	tr.SetDown(1, false)
	if _, err := tr.Send(context.Background(), raft.Message{From: 0, To: 1, Kind: raft.RequestVote}); err != nil {
		t.Fatalf("expected delivery after revive, got %v", err)
	}

	// Paused node does not process until unpaused; caller context expires.
	tr.Pause(1, true)
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := tr.Send(shortCtx, raft.Message{From: 0, To: 1, Kind: raft.RequestVote}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded while target paused, got %v", err)
	}

	tr.Pause(1, false)
	if _, err := tr.Send(context.Background(), raft.Message{From: 0, To: 1, Kind: raft.RequestVote}); err != nil {
		t.Fatalf("expected delivery after unpause, got %v", err)
	}
}
