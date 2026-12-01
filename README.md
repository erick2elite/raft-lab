# raft-lab

An interactive Raft consensus cluster in a single Go binary — elect leaders, replicate commands, kill nodes, pause processes, and partition the network, all rendered live in your browser from real protocol events.

> *"You can watch a partition heal and a minority log get truncated and rebuilt, live, in the browser."*

<!-- Record a short screen capture of Scenario 4 and save as docs/demo.gif -->
<!-- ![raft-lab partition heal demo](docs/demo.gif) -->

## Quickstart

Zero npm, zero Docker, zero external services, pure Go stdlib.

```bash
go run ./cmd/raft-lab
```

Open [http://localhost:8080](http://localhost:8080).

Flags:
- `-addr` (default `:8080`)
- `-nodes` (default `5`)
- `-data` (default `./data`)

## Architecture

```text
Browser (vanilla JS + SVG, zero build)
   │ GET /api/state   (ground-truth snapshot)
   │ WS  /ws          (200-event replay + live stream)
   ▼
HTTP/WS server (internal/server)          ── go:embed web/
   │ control + client commands
   ▼
Cluster orchestrator (internal/cluster)   ── kill / restart / pause / partition
   │ owns nodes + transport
   ▼
Raft nodes ×N (internal/raft)             ── single-goroutine inbox/tick loop
   │ fsync before RPC ack
   ▼
MemTransport (internal/transport)         ── partition matrix, down, pause, delay
   │
   ▼
data/node-<id>/ (meta.json + log.jsonl)   ── human-inspectable, replayed on restart
   ▲
Event bus (internal/events)               ── monotonic seq ring buffer ──► WS
```

## Four Demo Scenarios

### 1. Leader Election & Failover
1. Start `go run ./cmd/raft-lab` and open the UI. Within ~300ms, watch dashed `vote_request` / `vote_response` arrows and one node claim the gold crown (`leader`).
2. Click **Kill** on the current leader. Its circle dims to `DOWN`.
3. Watch the remaining four nodes time out, bump term on the **Term Timeline**, and elect a new leader.
4. Click **Restart** on the killed node. It boots from `data/node-<id>/` and rejoins as a `follower` at the new term.

### 2. Durable Replication & Crash Replay
1. Submit `SET a 1` and `SET b 2` from the command bar (`Auto (Leader)`). Watch blue `append_entries` and green `append_response` arrows, log blocks, `commitIndex` bars, and all 5 KV tables reach `CONVERGED`.
2. Inspect the durable files directly:
   ```bash
   cat data/node-0/meta.json
   cat data/node-0/log.jsonl
   ```
3. **Kill** one follower, submit `SET c 3`, then **Restart** that follower. Watch its volatile KV panel replay entries `1..2` from disk and catch up with entry `3` from the leader.

### 3. Live-Node Pause (GC Freeze Timeout)
1. Click **Pause** on the active leader. The node remains registered (reachable) with an amber dashed ring, but stops processing ticks and heartbeats.
2. Watch followers hit election timeout and elect a replacement leader in `T+1`.
3. Click **Resume** on the paused node and watch it receive the new leader's heartbeat and step down.

### 4. Partition Heal, Minority Log Truncation & Rebuild
1. Enter `0,1 | 2,3,4` (or click **Isolate Leader** if the leader is on `0` or `1`) and click **Split**. Link lines between the two groups turn dashed red.
2. Select the stale minority leader in the target dropdown (e.g. `Node 0`) and submit `SET stale old`. It appends an uncommitted block to the minority lane (cannot reach quorum of 3).
3. Switch the target back to `Auto (Leader)` and submit `SET live fresh`. The majority `{2,3,4}` elects a leader in a higher term and commits `SET live fresh` at the same log index.
4. Click **Heal Network**. Watch the minority node's conflicting block turn red, collapse (`scaleX(0)`), and rebuild from the majority log until all 5 KV panels show `CONVERGED`.

## Testing & Chaos Verification

- **1,000 randomized partitions, kills, restarts, pauses, and writes (`TestChaos1000IterationsSafetyAndConvergence`)** verify Election Safety, Log Matching, Leader Completeness, State-Machine Safety, and post-heal KV convergence.
- Targeted unit & deterministic cluster tests cover Figure 2 vote rules, the Figure 8 current-term commit rule, conflict truncation, crash-before-fsync log preservation, and WebSocket tail replay.

```bash
go vet ./...
go test -race ./...
```

## Non-Goals

| Out of scope | Why |
| --- | --- |
| Log compaction / snapshots | Biggest time sink in Raft and invisible in short demos; replay-from-zero on restart is intentional here. |
| Cluster membership changes | Joint consensus adds complexity without improving the core election/replication visualization. |
| Pre-Vote, CheckQuorum, leader stickiness | Optimizations that obscure raw Figure 2 split-vote and partition behaviors. |
| Linearizable reads (`ReadIndex`) | Write-only commands (`SET`/`DEL`) already prove replication and KV convergence. |
| Real network transport (TCP) | In-process `MemTransport` behind `raft.Transport` keeps startup single-command; TCP is a clean future drop-in. |
| Auth, TLS, metrics, multi-tenancy | Outside the scope of a local consensus teaching lab. |

## Repository Layout

- `cmd/raft-lab/main.go` — CLI flags, cluster startup, graceful `SIGINT` shutdown
- `internal/raft/` — `Node` inbox/tick state machine, Figure 2 RPCs, `FileLogStore`, `StateStore`, `KV`
- `internal/transport/` — `MemTransport` with bidirectional partitions, down/pause, drop/delay
- `internal/cluster/` — Cluster orchestrator and 1,000-step chaos property test
- `internal/events/` — Monotonic sequence ring-buffer `Bus`
- `internal/server/` — HTTP control/state API + stdlib RFC 6455 `/ws` endpoint
- `web/` — Embedded vanilla JS + SVG UI (`index.html`, `app.js`, `style.css`)
- `docs/design.md` — Concurrency invariants, durability guarantees, and transport seam

## Suggested GitHub Topics & License

Topics: `raft`, `distributed-systems`, `consensus`, `golang`, `visualization`, `svg`, `websocket`

Licensed under the [MIT License](LICENSE).
