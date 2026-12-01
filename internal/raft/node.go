package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"time"

	"raft-lab/internal/events"
)

const (
	defaultTickInterval       = 10 * time.Millisecond
	defaultHeartbeatInterval  = 50 * time.Millisecond
	defaultElectionTimeoutMin = 150 * time.Millisecond
	defaultElectionTimeoutMax = 300 * time.Millisecond
	maxAppendBatch            = 64
)

var ErrNodeStopped = errors.New("raft: node stopped")

// NotLeaderError indicates a client command arrived at a non-leader node.
type NotLeaderError struct {
	Leader int // -1 when current leader is unknown
}

func (e *NotLeaderError) Error() string {
	if e.Leader >= 0 {
		return fmt.Sprintf("raft: not leader (leader is %d)", e.Leader)
	}
	return "raft: not leader (leader unknown)"
}

// SubmitResult describes the log position assigned by the leader to a client command.
type SubmitResult struct {
	Index  uint64 `json:"index"`
	Term   uint64 `json:"term"`
	Leader int    `json:"leader"`
}

// NodeConfig configures a single Raft node instance.
type NodeConfig struct {
	ID                 int
	Peers              []int
	DataDir            string
	Transport          Transport
	Events             events.EventSink
	TickInterval       time.Duration
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	Logger             *slog.Logger
}

// NodeSnapshot is a point-in-time read-only view of a node's state fetched via its inbox.
type NodeSnapshot struct {
	ID          int
	Role        Role
	Term        uint64
	VotedFor    *int
	Leader      int
	Paused      bool
	CommitIndex uint64
	LastApplied uint64
	Log         []Entry
	KV          map[string]string
}

type submitOutcome struct {
	res SubmitResult
	err error
}

type replWork struct {
	ok   bool
	args AppendEntriesArgs
}

type inbound struct {
	msg        Message
	resp       chan<- Message
	snapResp   chan<- NodeSnapshot
	submitCmd  *string
	submitResp chan<- submitOutcome
	replPeer   int
	replResp   chan<- replWork
	pauseVal   *bool
	pauseAck   chan<- struct{}
	hadEntries bool
}

// Node implements a single Raft peer whose state is mutated exclusively in Run.
type Node struct {
	id                 int
	peers              []int
	inbox              chan inbound
	stopped            chan struct{}
	transport          Transport
	events             events.EventSink
	stateStore         *StateStore
	log                LogStore
	kv                 *KV
	state              PersistentState
	volatile           VolatileState
	leader             LeaderState
	knownLeader        int
	paused             bool
	role               Role
	votes              map[int]bool
	peerWake           map[int]chan struct{}
	tickInterval       time.Duration
	heartbeatInterval  time.Duration
	electionTimeoutMin time.Duration
	electionTimeoutMax time.Duration
	electionTimeout    time.Duration
	electionElapsed    time.Duration
	rng                *rand.Rand
	runCtx             context.Context
	roleCtx            context.Context
	roleCancel         context.CancelFunc
	logger             *slog.Logger
}

// NewNode initializes a Raft node, loading any durable metadata and log from cfg.DataDir.
func NewNode(cfg NodeConfig) (*Node, error) {
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("node %d: DataDir is required", cfg.ID)
	}
	stateStore, err := NewStateStore(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("node %d state store: %w", cfg.ID, err)
	}
	persisted, err := stateStore.Load()
	if err != nil {
		return nil, fmt.Errorf("node %d load state: %w", cfg.ID, err)
	}
	logStore, err := NewFileLogStore(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("node %d log store: %w", cfg.ID, err)
	}

	tick := cfg.TickInterval
	if tick <= 0 {
		tick = defaultTickInterval
	}
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = defaultHeartbeatInterval
	}
	eMin := cfg.ElectionTimeoutMin
	if eMin <= 0 {
		eMin = defaultElectionTimeoutMin
	}
	eMax := cfg.ElectionTimeoutMax
	if eMax <= eMin {
		eMax = eMin * 2
		if cfg.ElectionTimeoutMin <= 0 {
			eMax = defaultElectionTimeoutMax
		}
	}
	sink := cfg.Events
	if sink == nil {
		sink = events.NopSink{}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	n := &Node{
		id:                 cfg.ID,
		peers:              append([]int(nil), cfg.Peers...),
		inbox:              make(chan inbound, 256),
		stopped:            make(chan struct{}),
		transport:          cfg.Transport,
		events:             sink,
		stateStore:         stateStore,
		log:                logStore,
		kv:                 NewKV(),
		state:              persisted,
		knownLeader:        -1,
		role:               Follower,
		tickInterval:       tick,
		heartbeatInterval:  hb,
		electionTimeoutMin: eMin,
		electionTimeoutMax: eMax,
		// Mix node ID into seed so nodes starting simultaneously choose distinct timeouts.
		rng:    rand.New(rand.NewSource(time.Now().UnixNano() + int64(cfg.ID)*1_000_003)),
		logger: logger,
	}
	n.resetElectionTimer()
	return n, nil
}

// HandleRPC enqueues an inbound RPC on the node's inbox without touching Raft state.
func (n *Node) HandleRPC(ctx context.Context, msg Message) (Message, error) {
	// Buffered by 1 so the tick goroutine never blocks replying to a cancelled caller.
	respCh := make(chan Message, 1)
	req := inbound{msg: msg, resp: respCh}

	select {
	case n.inbox <- req:
	case <-n.stopped:
		return Message{}, ErrNodeStopped
	case <-ctx.Done():
		return Message{}, ctx.Err()
	}

	select {
	case resp := <-respCh:
		return resp, nil
	case <-n.stopped:
		return Message{}, ErrNodeStopped
	case <-ctx.Done():
		return Message{}, ctx.Err()
	}
}

// Snapshot fetches a consistent copy of node state through the inbox without locks.
func (n *Node) Snapshot(ctx context.Context) (NodeSnapshot, error) {
	ch := make(chan NodeSnapshot, 1)
	select {
	case n.inbox <- inbound{snapResp: ch}:
	case <-n.stopped:
		return NodeSnapshot{}, ErrNodeStopped
	case <-ctx.Done():
		return NodeSnapshot{}, ctx.Err()
	}

	select {
	case snap := <-ch:
		return snap, nil
	case <-n.stopped:
		return NodeSnapshot{}, ErrNodeStopped
	case <-ctx.Done():
		return NodeSnapshot{}, ctx.Err()
	}
}

// Submit appends a client command on the leader (returning *NotLeaderError on followers/candidates).
func (n *Node) Submit(ctx context.Context, command string) (SubmitResult, error) {
	ch := make(chan submitOutcome, 1)
	cmd := command
	select {
	case n.inbox <- inbound{submitCmd: &cmd, submitResp: ch}:
	case <-n.stopped:
		return SubmitResult{}, ErrNodeStopped
	case <-ctx.Done():
		return SubmitResult{}, ctx.Err()
	}

	select {
	case out := <-ch:
		return out.res, out.err
	case <-n.stopped:
		return SubmitResult{}, ErrNodeStopped
	case <-ctx.Done():
		return SubmitResult{}, ctx.Err()
	}
}

// SetPaused freezes or resumes protocol tick/replication processing via the inbox.
func (n *Node) SetPaused(ctx context.Context, paused bool) error {
	ack := make(chan struct{}, 1)
	val := paused
	select {
	case n.inbox <- inbound{pauseVal: &val, pauseAck: ack}:
	case <-n.stopped:
		return ErrNodeStopped
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case <-ack:
		return nil
	case <-n.stopped:
		return ErrNodeStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run owns all Raft state mutations via a single tick/inbox select loop.
func (n *Node) Run(ctx context.Context) {
	defer close(n.stopped)
	n.runCtx = ctx
	defer n.cancelRole()

	ticker := time.NewTicker(n.tickInterval)
	defer ticker.Stop()

	n.logger.Info("node started",
		"node", n.id,
		"term", n.state.CurrentTerm,
		"role", n.role.String(),
		"last_index", n.log.LastIndex(),
	)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.onTick()
		case in := <-n.inbox:
			switch {
			case in.snapResp != nil:
				in.snapResp <- n.takeSnapshot()
			case in.pauseVal != nil:
				n.paused = *in.pauseVal
				in.pauseAck <- struct{}{}
			case in.submitCmd != nil:
				in.submitResp <- n.handleSubmit(*in.submitCmd)
			case in.replResp != nil:
				in.replResp <- n.buildAppendWork(in.replPeer)
			default:
				if !n.paused {
					n.handle(in.msg, in.resp, in.hadEntries)
				}
			}
		}
	}
}

func (n *Node) takeSnapshot() NodeSnapshot {
	var votedFor *int
	if n.state.VotedFor != nil {
		v := *n.state.VotedFor
		votedFor = &v
	}
	return NodeSnapshot{
		ID:          n.id,
		Role:        n.role,
		Term:        n.state.CurrentTerm,
		VotedFor:    votedFor,
		Leader:      n.knownLeader,
		Paused:      n.paused,
		CommitIndex: n.volatile.CommitIndex,
		LastApplied: n.volatile.LastApplied,
		Log:         n.log.Slice(1, n.log.LastIndex()+1),
		KV:          n.kv.Snapshot(),
	}
}

func (n *Node) onTick() {
	if n.paused || n.role == Leader {
		return
	}

	n.electionElapsed += n.tickInterval
	if n.electionElapsed >= n.electionTimeout {
		n.startElection()
	}
}

func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	span := n.electionTimeoutMax - n.electionTimeoutMin
	if span <= 0 {
		n.electionTimeout = n.electionTimeoutMin
		return
	}
	n.electionTimeout = n.electionTimeoutMin + time.Duration(n.rng.Int63n(int64(span)))
}

func (n *Node) cancelRole() {
	if n.roleCancel != nil {
		n.roleCancel()
		n.roleCancel = nil
	}
	n.roleCtx = nil
	n.peerWake = nil
}

func (n *Node) rpcTimeout() time.Duration {
	if n.electionTimeoutMin > 0 {
		return n.electionTimeoutMin
	}
	return defaultElectionTimeoutMin
}

func (n *Node) quorum() int {
	return (len(n.peers)+1)/2 + 1
}

func (n *Node) votesGranted() int {
	count := 0
	for _, granted := range n.votes {
		if granted {
			count++
		}
	}
	return count
}

// becomeFollower centralizes role cancellation and term/role step-down so no background
// candidate or leader replication goroutine outlives its term.
func (n *Node) becomeFollower(term uint64) {
	n.cancelRole()
	n.votes = nil

	if term > n.state.CurrentTerm {
		n.state.CurrentTerm = term
		n.state.VotedFor = nil
		n.knownLeader = -1
		if err := n.stateStore.Save(n.state); err != nil {
			n.logger.Error("persist state on step-down failed",
				"node", n.id,
				"term", n.state.CurrentTerm,
				"role", n.role.String(),
				"err", err,
			)
		}
	}

	if n.role != Follower {
		prev := n.role
		n.role = Follower
		n.emitStateChange(prev, Follower)
	}
}

func (n *Node) startElection() {
	n.cancelRole()

	prevRole := n.role
	n.role = Candidate
	n.knownLeader = -1
	n.state.CurrentTerm++
	self := n.id
	n.state.VotedFor = &self
	// Persistence-before-campaign (§4.3): durable term+vote prevents double-voting across restarts.
	if err := n.stateStore.Save(n.state); err != nil {
		n.logger.Error("persist state on election start failed",
			"node", n.id,
			"term", n.state.CurrentTerm,
			"role", n.role.String(),
			"err", err,
		)
		return
	}

	n.resetElectionTimer()
	n.votes = map[int]bool{n.id: true}

	if prevRole != Candidate {
		n.emitStateChange(prevRole, Candidate)
	}
	n.events.Emit(events.Event{
		Node: n.id,
		Type: "election_start",
		Term: n.state.CurrentTerm,
	})
	n.logger.Info("election started",
		"node", n.id,
		"term", n.state.CurrentTerm,
		"role", n.role.String(),
	)

	if n.votesGranted() >= n.quorum() {
		n.becomeLeader()
		return
	}

	roleCtx, cancel := context.WithCancel(n.runCtx)
	n.roleCtx = roleCtx
	n.roleCancel = cancel

	args := RequestVoteArgs{
		Term:         n.state.CurrentTerm,
		CandidateID:  n.id,
		LastLogIndex: n.log.LastIndex(),
		LastLogTerm:  n.log.LastTerm(),
	}

	for _, peer := range n.peers {
		n.events.Emit(events.Event{
			Node: n.id,
			Type: "vote_request",
			Term: args.Term,
			From: events.Peer(n.id),
			To:   events.Peer(peer),
		})
		n.sendVoteAsync(roleCtx, peer, args)
	}
}

func (n *Node) sendVoteAsync(ctx context.Context, peer int, args RequestVoteArgs) {
	if n.transport == nil {
		return
	}
	msg := Message{
		From:    n.id,
		To:      peer,
		Kind:    RequestVote,
		Term:    args.Term,
		Payload: args,
	}
	go func() {
		rpcCtx, cancel := context.WithTimeout(ctx, n.rpcTimeout())
		defer cancel()
		resp, err := n.transport.Send(rpcCtx, msg)
		if err != nil {
			return
		}
		select {
		case n.inbox <- inbound{msg: resp}:
		case <-ctx.Done():
		case <-n.stopped:
		}
	}()
}

func (n *Node) becomeLeader() {
	n.cancelRole()

	prevRole := n.role
	n.role = Leader
	n.knownLeader = n.id

	nextIdx := n.log.LastIndex() + 1
	n.leader = LeaderState{
		NextIndex:  make(map[int]uint64, len(n.peers)),
		MatchIndex: make(map[int]uint64, len(n.peers)),
	}
	n.peerWake = make(map[int]chan struct{}, len(n.peers))
	for _, peer := range n.peers {
		n.leader.NextIndex[peer] = nextIdx
		n.leader.MatchIndex[peer] = 0
		n.peerWake[peer] = make(chan struct{}, 1)
	}

	roleCtx, cancel := context.WithCancel(n.runCtx)
	n.roleCtx = roleCtx
	n.roleCancel = cancel

	if prevRole != Leader {
		n.emitStateChange(prevRole, Leader)
	}
	n.events.Emit(events.Event{
		Node: n.id,
		Type: "leader_elected",
		Term: n.state.CurrentTerm,
	})
	n.logger.Info("leader elected",
		"node", n.id,
		"term", n.state.CurrentTerm,
		"role", n.role.String(),
	)

	// Spawn one persistent replication goroutine per follower (§3.1), cancelled in becomeFollower.
	for _, peer := range n.peers {
		go n.runReplicator(roleCtx, peer, n.peerWake[peer])
	}
}

func (n *Node) runReplicator(roleCtx context.Context, peer int, wakeCh <-chan struct{}) {
	for {
		workCh := make(chan replWork, 1)
		select {
		case n.inbox <- inbound{replPeer: peer, replResp: workCh}:
		case <-roleCtx.Done():
			return
		case <-n.stopped:
			return
		}

		var work replWork
		select {
		case work = <-workCh:
		case <-roleCtx.Done():
			return
		case <-n.stopped:
			return
		}

		if work.ok && n.transport != nil {
			args := work.args
			hadEntries := len(args.Entries) > 0
			if hadEntries {
				n.events.Emit(events.Event{
					Node:  n.id,
					Type:  "append_entries",
					Term:  args.Term,
					From:  events.Peer(n.id),
					To:    events.Peer(peer),
					Index: args.Entries[len(args.Entries)-1].Index,
				})
			} else {
				n.events.Emit(events.Event{
					Node: n.id,
					Type: "heartbeat",
					Term: args.Term,
					From: events.Peer(n.id),
					To:   events.Peer(peer),
				})
			}

			rpcCtx, cancel := context.WithTimeout(roleCtx, n.rpcTimeout())
			resp, err := n.transport.Send(rpcCtx, Message{
				From:    n.id,
				To:      peer,
				Kind:    AppendEntries,
				Term:    args.Term,
				Payload: args,
			})
			cancel()

			if err == nil {
				select {
				case n.inbox <- inbound{msg: resp, hadEntries: hadEntries}:
				case <-roleCtx.Done():
					return
				case <-n.stopped:
					return
				}
			}
		}

		timer := time.NewTimer(n.heartbeatInterval)
		select {
		case <-wakeCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		case <-roleCtx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-n.stopped:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		}
	}
}

func (n *Node) buildAppendWork(peer int) replWork {
	if n.paused || n.role != Leader {
		return replWork{ok: false}
	}
	nextIdx := n.leader.NextIndex[peer]
	if nextIdx < 1 {
		nextIdx = 1
	}
	prevIdx := nextIdx - 1
	prevTerm, _ := n.log.Term(prevIdx)

	last := n.log.LastIndex()
	to := last + 1
	if to > nextIdx+maxAppendBatch {
		to = nextIdx + maxAppendBatch
	}
	entries := n.log.Slice(nextIdx, to)

	return replWork{
		ok: true,
		args: AppendEntriesArgs{
			Term:         n.state.CurrentTerm,
			LeaderID:     n.id,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: n.volatile.CommitIndex,
		},
	}
}

func (n *Node) wakePeer(peer int) {
	ch, ok := n.peerWake[peer]
	if !ok {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (n *Node) wakeAllPeers() {
	for peer := range n.peerWake {
		n.wakePeer(peer)
	}
}

func (n *Node) handleSubmit(command string) submitOutcome {
	if n.role != Leader {
		return submitOutcome{err: &NotLeaderError{Leader: n.knownLeader}}
	}
	entry := Entry{
		Index:   n.log.LastIndex() + 1,
		Term:    n.state.CurrentTerm,
		Command: command,
	}
	// Persist locally before broadcasting to peers (§4.3).
	if err := n.log.Append([]Entry{entry}); err != nil {
		return submitOutcome{err: fmt.Errorf("append client entry: %w", err)}
	}
	n.events.Emit(events.Event{
		Node:    n.id,
		Type:    "log_append",
		Term:    entry.Term,
		Index:   entry.Index,
		Command: entry.Command,
	})

	n.advanceLeaderCommit()
	n.wakeAllPeers()

	return submitOutcome{
		res: SubmitResult{
			Index:  entry.Index,
			Term:   entry.Term,
			Leader: n.id,
		},
	}
}

func (n *Node) handle(msg Message, resp chan<- Message, hadEntries bool) {
	switch msg.Kind {
	case RequestVote:
		args, ok := msg.Payload.(RequestVoteArgs)
		if !ok {
			return
		}
		reply := n.handleRequestVote(args)
		if resp != nil {
			resp <- Message{
				From:    n.id,
				To:      msg.From,
				Kind:    RequestVoteResp,
				Term:    n.state.CurrentTerm,
				Payload: reply,
			}
		}
	case RequestVoteResp:
		reply, ok := msg.Payload.(RequestVoteReply)
		if !ok {
			return
		}
		n.handleRequestVoteResp(msg.From, msg.Term, reply)
	case AppendEntries:
		args, ok := msg.Payload.(AppendEntriesArgs)
		if !ok {
			return
		}
		reply := n.handleAppendEntries(args)
		if resp != nil {
			resp <- Message{
				From:    n.id,
				To:      msg.From,
				Kind:    AppendEntriesResp,
				Term:    n.state.CurrentTerm,
				Payload: reply,
			}
		}
	case AppendEntriesResp:
		reply, ok := msg.Payload.(AppendEntriesReply)
		if !ok {
			return
		}
		n.handleAppendEntriesResp(msg.From, msg.Term, reply, hadEntries)
	default:
		n.logger.Warn("unexpected inbound message kind",
			"node", n.id,
			"term", n.state.CurrentTerm,
			"role", n.role.String(),
			"kind", msg.Kind.String(),
		)
	}
}

func (n *Node) handleRequestVote(args RequestVoteArgs) RequestVoteReply {
	if args.Term < n.state.CurrentTerm {
		return RequestVoteReply{Term: n.state.CurrentTerm, VoteGranted: false}
	}
	if args.Term > n.state.CurrentTerm {
		n.becomeFollower(args.Term)
	}

	canVote := n.state.VotedFor == nil || *n.state.VotedFor == args.CandidateID
	myLastTerm := n.log.LastTerm()
	myLastIndex := n.log.LastIndex()
	upToDate := args.LastLogTerm > myLastTerm ||
		(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIndex)

	granted := canVote && upToDate
	if granted {
		if n.state.VotedFor == nil || *n.state.VotedFor != args.CandidateID {
			cand := args.CandidateID
			n.state.VotedFor = &cand
			// Persistence-before-ack (§4.3): fsync vote before returning VoteGranted=true.
			if err := n.stateStore.Save(n.state); err != nil {
				n.logger.Error("persist vote failed",
					"node", n.id,
					"term", n.state.CurrentTerm,
					"role", n.role.String(),
					"err", err,
				)
				n.state.VotedFor = nil
				return RequestVoteReply{Term: n.state.CurrentTerm, VoteGranted: false}
			}
		}
		n.resetElectionTimer()
	}

	return RequestVoteReply{
		Term:        n.state.CurrentTerm,
		VoteGranted: granted,
	}
}

func (n *Node) handleRequestVoteResp(from int, respTerm uint64, reply RequestVoteReply) {
	detail, _ := json.Marshal(struct {
		Granted bool `json:"granted"`
	}{Granted: reply.VoteGranted})
	n.events.Emit(events.Event{
		Node:   n.id,
		Type:   "vote_response",
		Term:   reply.Term,
		From:   events.Peer(from),
		To:     events.Peer(n.id),
		Detail: detail,
	})

	if reply.Term > n.state.CurrentTerm {
		n.becomeFollower(reply.Term)
		return
	}
	if n.role != Candidate || respTerm != n.state.CurrentTerm || reply.Term != n.state.CurrentTerm {
		return
	}
	if reply.VoteGranted {
		n.votes[from] = true
		if n.votesGranted() >= n.quorum() {
			n.becomeLeader()
		}
	}
}

func (n *Node) handleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	if args.Term < n.state.CurrentTerm {
		return AppendEntriesReply{Term: n.state.CurrentTerm, Success: false}
	}
	if args.Term > n.state.CurrentTerm || n.role != Follower {
		n.becomeFollower(args.Term)
	}
	n.knownLeader = args.LeaderID
	n.resetElectionTimer()

	if args.PrevLogIndex > 0 {
		term, ok := n.log.Term(args.PrevLogIndex)
		if !ok || term != args.PrevLogTerm {
			return AppendEntriesReply{Term: n.state.CurrentTerm, Success: false}
		}
	}

	var toAppend []Entry
	var truncatedFrom uint64
	for i, entry := range args.Entries {
		existingTerm, exists := n.log.Term(entry.Index)
		if exists {
			if existingTerm != entry.Term {
				truncatedFrom = entry.Index
				if err := n.log.TruncateFrom(entry.Index); err != nil {
					n.logger.Error("truncate conflicting log failed",
						"node", n.id,
						"term", n.state.CurrentTerm,
						"role", n.role.String(),
						"index", entry.Index,
						"err", err,
					)
					return AppendEntriesReply{Term: n.state.CurrentTerm, Success: false}
				}
				toAppend = args.Entries[i:]
				break
			}
			continue
		}
		toAppend = args.Entries[i:]
		break
	}

	if len(toAppend) > 0 {
		// Persistence-before-ack (§4.3): fsync appended entries before returning Success=true.
		if err := n.log.Append(toAppend); err != nil {
			n.logger.Error("append replicated entries failed",
				"node", n.id,
				"term", n.state.CurrentTerm,
				"role", n.role.String(),
				"err", err,
			)
			return AppendEntriesReply{Term: n.state.CurrentTerm, Success: false}
		}
		for idx, e := range toAppend {
			var detail json.RawMessage
			if idx == 0 && truncatedFrom > 0 {
				detail, _ = json.Marshal(struct {
					TruncatedFrom uint64 `json:"truncated_from"`
				}{TruncatedFrom: truncatedFrom})
			}
			n.events.Emit(events.Event{
				Node:    n.id,
				Type:    "log_append",
				Term:    e.Term,
				Index:   e.Index,
				Command: e.Command,
				Detail:  detail,
			})
		}
	}

	lastNewIndex := args.PrevLogIndex + uint64(len(args.Entries))
	if args.LeaderCommit > n.volatile.CommitIndex {
		newCommit := args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if newCommit > n.volatile.CommitIndex {
			n.volatile.CommitIndex = newCommit
			n.events.Emit(events.Event{
				Node:  n.id,
				Type:  "commit",
				Term:  n.state.CurrentTerm,
				Index: n.volatile.CommitIndex,
			})
			n.applyCommitted()
		}
	}

	return AppendEntriesReply{
		Term:       n.state.CurrentTerm,
		Success:    true,
		MatchIndex: lastNewIndex,
	}
}

func (n *Node) handleAppendEntriesResp(from int, respTerm uint64, reply AppendEntriesReply, hadEntries bool) {
	if hadEntries || !reply.Success {
		detail, _ := json.Marshal(struct {
			Success    bool   `json:"success"`
			MatchIndex uint64 `json:"match_index"`
		}{Success: reply.Success, MatchIndex: reply.MatchIndex})
		n.events.Emit(events.Event{
			Node:   n.id,
			Type:   "append_response",
			Term:   reply.Term,
			From:   events.Peer(from),
			To:     events.Peer(n.id),
			Detail: detail,
		})
	}

	if reply.Term > n.state.CurrentTerm {
		n.becomeFollower(reply.Term)
		return
	}
	if n.role != Leader || respTerm != n.state.CurrentTerm || reply.Term != n.state.CurrentTerm {
		return
	}

	if reply.Success {
		if reply.MatchIndex > n.leader.MatchIndex[from] {
			n.leader.MatchIndex[from] = reply.MatchIndex
		}
		if reply.MatchIndex+1 > n.leader.NextIndex[from] {
			n.leader.NextIndex[from] = reply.MatchIndex + 1
		}
		n.advanceLeaderCommit()
		if n.leader.NextIndex[from] <= n.log.LastIndex() {
			n.wakePeer(from)
		}
		return
	}

	if n.leader.NextIndex[from] > 1 {
		n.leader.NextIndex[from]--
		n.wakePeer(from)
	}
}

// advanceLeaderCommit implements Figure 2's current-term commit rule (§4.6):
// only commit N when a majority holds N AND log[N].Term == currentTerm.
func (n *Node) advanceLeaderCommit() {
	if n.role != Leader {
		return
	}
	lastIdx := n.log.LastIndex()
	for idx := lastIdx; idx > n.volatile.CommitIndex; idx-- {
		term, ok := n.log.Term(idx)
		if !ok || term != n.state.CurrentTerm {
			continue
		}
		replicated := 1 // leader itself holds idx
		for _, peer := range n.peers {
			if n.leader.MatchIndex[peer] >= idx {
				replicated++
			}
		}
		if replicated >= n.quorum() {
			n.volatile.CommitIndex = idx
			n.events.Emit(events.Event{
				Node:  n.id,
				Type:  "commit",
				Term:  n.state.CurrentTerm,
				Index: idx,
			})
			n.applyCommitted()
			return
		}
	}
}

func (n *Node) applyCommitted() {
	for n.volatile.LastApplied < n.volatile.CommitIndex {
		nextIdx := n.volatile.LastApplied + 1
		entries := n.log.Slice(nextIdx, nextIdx+1)
		if len(entries) == 0 {
			break
		}
		entry := entries[0]
		delta, err := n.kv.Apply(entry.Command)
		n.volatile.LastApplied = nextIdx
		if err != nil {
			n.logger.Warn("apply command failed",
				"node", n.id,
				"term", n.state.CurrentTerm,
				"role", n.role.String(),
				"index", nextIdx,
				"command", entry.Command,
				"err", err,
			)
			continue
		}
		detail, _ := json.Marshal(delta)
		n.events.Emit(events.Event{
			Node:    n.id,
			Type:    "applied",
			Term:    entry.Term,
			Index:   entry.Index,
			Command: entry.Command,
			Detail:  detail,
		})
	}
}

func (n *Node) emitStateChange(from, to Role) {
	detail, _ := json.Marshal(struct {
		From string `json:"from"`
		To   string `json:"to"`
	}{From: from.String(), To: to.String()})
	n.events.Emit(events.Event{
		Node:   n.id,
		Type:   "state_change",
		Term:   n.state.CurrentTerm,
		Detail: detail,
	})
}
