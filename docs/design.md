# raft-lab Design Notes

## 1. Concurrency Model (Single-Goroutine State Ownership)

Every `raft.Node` owns its mutable consensus state (`role`, `PersistentState`, `VolatileState`, `LeaderState`, `knownLeader`, `paused`, timers) exclusively inside its `Run(ctx)` goroutine.

- **No mutexes on Raft state.** Inbound RPCs (`HandleRPC`), read snapshots (`Snapshot`), client writes (`Submit`), and pause toggles (`SetPaused`) push a request with a 1-buffered response channel onto `n.inbox` and select on the response, `ctx.Done()`, or `n.stopped`.
- **No blocking I/O in `Run`.** Outgoing `RequestVote` RPCs and per-peer `AppendEntries` replication loops (`runReplicator`) execute in child goroutines keyed on `roleCtx`. Those child goroutines never mutate `Node` fields directly: they pull `AppendEntriesArgs` from `n.inbox` and post RPC replies back to `n.inbox`.
- **Centralized cancellation.** `becomeFollower(term)` is the single place that invokes `cancelRole()`, immediately terminating stale candidate elections or leader replication workers on step-down or higher-term discovery.

## 2. Persistence-Before-Ack Rule

Raft safety across crash-restart cycles depends on two strict durability boundaries before any RPC response leaves a node:

1. **Votes & terms (`internal/raft/state.go`):** Before sending `RequestVote` (self-vote on term bump) or replying `VoteGranted: true`, `StateStore.Save` writes `meta.json.tmp`, calls `f.Sync()`, atomically `os.Rename`s over `meta.json`, and calls `fsync` on the parent directory (skipped on Windows where directory handles reject `FlushFileBuffers` without backup privileges). Without this, a node that crashes after voting could reboot and vote for a second candidate in the same term.
2. **Replicated log entries (`internal/raft/log.go`):** Before replying `Success: true` to `AppendEntries` or advancing `commitIndex` on a leader, `FileLogStore.Append` writes JSONL lines to `log.jsonl` and calls `f.Sync()` (rolling back file size and in-memory slice on failure). `TruncateFrom` rewrites `log.jsonl` atomically via `atomicWriteFile` before acknowledging overwrites.

`commitIndex`, `lastApplied`, and the derived `KV` map are intentionally volatile. On restart, a node reloads `meta.json` and `log.jsonl`, starts at `commitIndex = 0`, and lets the cluster leader re-establish the commit point via `AppendEntries.LeaderCommit`, replaying entries into `KV` in order.

## 3. Transport Seam (`internal/raft.Transport`)

`internal/raft` depends only on:

```go
type Transport interface {
    Send(ctx context.Context, msg Message) (Message, error)
}
```

`internal/transport.MemTransport` implements this interface in-process and owns the fault matrix (`SetPartition`, `SetDown`, `Pause`, `SetDropRate`, `SetDelay`). Because all RPC envelopes, serialization semantics, and timeouts cross this single boundary, swapping `MemTransport` for an HTTP or TCP transport requires zero changes to `internal/raft`.

## 4. Protocol-Boundary Events & UI Projection

`Node` and `Cluster` emit structured events (`internal/events.Event`) at every protocol transition (`state_change`, `election_start`, `vote_request`, `vote_response`, `heartbeat`, `append_entries`, `append_response`, `log_append`, `commit`, `applied`, `leader_elected`, `node_down`, `node_up`, `partition_change`).

- `internal/events.Bus` assigns a monotonic `seq`, retains a 2,000-event ring buffer for WebSocket reconnect replay, and fans out non-blockingly so slow browser clients never stall consensus.
- The frontend (`web/app.js`) seeds ground truth from `GET /api/state`, applies `/ws` frames via a pure `reduceEvent` switch, refetches `/api/state` on reconnect or `seq` gaps, and rate-limits `heartbeat` arrow pulses in the UI reducer rather than suppressing protocol events on the wire.

## 5. Explicit Non-Goals

| Out of scope | Rationale |
| --- | --- |
| Log compaction / snapshots | Largest implementation surface in Raft and invisible in short demos; logs replay from index 1 on restart. |
| Dynamic cluster membership | Joint consensus / single-server changes obscure core election and replication mechanics in the UI. |
| Pre-Vote, CheckQuorum, leader stickiness | Optimizations that alter or hide raw Figure 2 split-vote and partition behaviors. |
| Linearizable reads (`ReadIndex`) | Write-only `SET`/`DEL` commands already prove log replication and state-machine convergence. |
| Real network transport (TCP/gRPC) | In-process `MemTransport` behind `raft.Transport` enables deterministic fast tests and one-command startup. |
| Auth, TLS, metrics, multi-tenancy | Unnecessary complexity for a single-binary local consensus lab. |
