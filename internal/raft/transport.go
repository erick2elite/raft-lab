package raft

import "context"

// MessageKind identifies the Raft RPC type carried by Message.
type MessageKind int

const (
	RequestVote MessageKind = iota + 1
	RequestVoteResp
	AppendEntries
	AppendEntriesResp
)

func (k MessageKind) String() string {
	switch k {
	case RequestVote:
		return "RequestVote"
	case RequestVoteResp:
		return "RequestVoteResp"
	case AppendEntries:
		return "AppendEntries"
	case AppendEntriesResp:
		return "AppendEntriesResp"
	default:
		return "Unknown"
	}
}

// Message is the transport-agnostic RPC envelope exchanged between Raft nodes.
type Message struct {
	From    int
	To      int
	Kind    MessageKind
	Term    uint64
	Payload any
}

// RequestVoteArgs carries Figure 2 RequestVote RPC arguments.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteReply carries Figure 2 RequestVote RPC results.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs carries Figure 2 AppendEntries RPC arguments.
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     int
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

// AppendEntriesReply carries Figure 2 AppendEntries RPC results.
type AppendEntriesReply struct {
	Term       uint64
	Success    bool
	MatchIndex uint64
}

// Transport delivers synchronous RPC messages between nodes.
// Keeping this behind a single interface lets us swap in TCP later without changing Raft.
type Transport interface {
	Send(ctx context.Context, msg Message) (Message, error)
}
