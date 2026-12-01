package raft_test

import (
	"context"
	"testing"
	"time"

	"raft-lab/internal/raft"
	"raft-lab/internal/transport"
)

func TestTwoNodesExchangeMessageViaTickLoop(t *testing.T) {
	tr := transport.NewMemTransport([]int{0, 1})

	n0, err := raft.NewNode(raft.NodeConfig{
		ID:           0,
		Peers:        []int{1},
		DataDir:      t.TempDir(),
		Transport:    tr,
		TickInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewNode 0: %v", err)
	}
	n1, err := raft.NewNode(raft.NodeConfig{
		ID:           1,
		Peers:        []int{0},
		DataDir:      t.TempDir(),
		Transport:    tr,
		TickInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewNode 1: %v", err)
	}

	tr.Register(0, n0.HandleRPC)
	tr.Register(1, n1.HandleRPC)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go n0.Run(ctx)
	go n1.Run(ctx)

	rpcCtx, rpcCancel := context.WithTimeout(ctx, time.Second)
	defer rpcCancel()

	resp, err := tr.Send(rpcCtx, raft.Message{
		From: 0,
		To:   1,
		Kind: raft.RequestVote,
		Term: 1,
		Payload: raft.RequestVoteArgs{
			Term:        1,
			CandidateID: 0,
		},
	})
	if err != nil {
		t.Fatalf("Send 0->1: %v", err)
	}
	if resp.From != 1 || resp.To != 0 || resp.Kind != raft.RequestVoteResp {
		t.Fatalf("unexpected response envelope: %+v", resp)
	}
	if _, ok := resp.Payload.(raft.RequestVoteReply); !ok {
		t.Fatalf("expected RequestVoteReply payload, got %T", resp.Payload)
	}
}
