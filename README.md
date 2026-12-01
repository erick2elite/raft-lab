# raft-lab

[![CI](https://github.com/erick2elite/raft-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/erick2elite/raft-lab/actions/workflows/ci.yml)

An interactive Raft consensus cluster in a single Go binary — elect leaders, replicate commands, kill nodes, pause processes, and partition the network, all rendered live in your browser from real protocol events.

> *"You can watch a partition heal and a minority log get truncated and rebuilt, live, in the browser."*

<!-- Record a short screen capture of Scenario 4 and save as docs/demo.gif -->
<!-- ![raft-lab partition heal demo](docs/demo.gif) -->

## Highlights

- **Single binary, zero external dependencies:** Pure Go (`go 1.22`) standard library backend + embedded vanilla JS/SVG frontend (`go:embed web/`). No npm, no Docker, no external databases.
- **Real Figure 2 Raft protocol:** Randomized election timeouts, leader heartbeats, term step-downs, Figure 8 current-term commit restriction, log conflict truncation, and crash-safe persistence before RPC acknowledgment.
- **Interactive fault injection:** Kill and restart nodes from disk, pause/resume live nodes (simulating GC freezes), and split or heal arbitrary network partition matrices.
- **Live protocol observability:** Every RPC and state transition is emitted to an event bus with monotonic sequence numbers and streamed over a stdlib RFC 6455 WebSocket (`/ws`).

## Quickstart

### Prerequisites

- **Go 1.22+** (for building and running from source)

### Run from source

```bash
go run ./cmd/raft-lab
```

Open [http://localhost:8080](http://localhost:8080).

### CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `-addr` | `:8080` | HTTP listen address |
| `-nodes` | `5` | Number of Raft nodes in the cluster (`0..N-1`) |
| `-data` | `./data` | Directory for per-node persistent state and logs |

### Build & Makefile Targets

```bash
make demo    # Clear ./data and start a fresh 5-node cluster on :8080
make build   # Build binary to bin/raft-lab
make run     # Run with default flags (replays existing ./data if present)
make vet     # Run go vet ./...
make test    # Run go test -v ./...
make race    # Run go test -race -v ./...
make fmt     # Format all Go files with gofmt -w .
make clean   # Remove ./bin and ./data
```

## Browser UI Overview

The embedded web UI ([web/index.html](web/index.html)) renders six synchronized panels:

1. **Cluster Graph** — Interactive SVG topology showing node roles (`Leader`, `Candidate`, `Follower`, `Down`, paused amber ring), partition links, and animated `Vote`, `Append OK`, and `Fail` RPC arrows.
2. **Controls** — Command bar (`Auto (Leader)` or target a specific node), Partition Matrix builder (`Split`, `Isolate Leader`, `Heal`), and per-node **Kill / Restart** and **Pause / Resume** buttons.
3. **Term Timeline** — Color-coded history of elected terms left-to-right, matched to log block colors.
4. **Replicated Logs** — Per-node log lanes showing term colors, `commitIndex` bars, and animated red conflict truncation on partition heal.
5. **KV State Machines** — Per-node derived key-value tables with a live `CONVERGED` / `SYNCING` indicator.
6. **Protocol Event Stream** — Filterable live feed (`All`, `Elections`, `Replication`, `Faults`) backed by `/ws`.

### Supported KV Commands

Commands are replicated as Raft log entries and applied deterministically in log order ([internal/raft/kv.go](internal/raft/kv.go)):

| Command | Example | Behavior |
| --- | --- | --- |
| `SET <key> <value>` | `SET greeting hello world` | Sets `<key>` to `<value>` (values may contain spaces) |
| `DEL <key>` | `DEL greeting` | Removes `<key>` from the KV store |

## Architecture & Defaults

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
Event bus (internal/events)               ── monotonic seq ring buffer (2,000) ──► WS
```

### Default Protocol & Bus Parameters

| Parameter | Default | Source |
| --- | --- | --- |
| Tick interval | `10ms` | [internal/raft/node.go](internal/raft/node.go) |
| Heartbeat interval | `50ms` | [internal/raft/node.go](internal/raft/node.go) |
| Election timeout | `150ms–300ms` (randomized) | [internal/raft/node.go](internal/raft/node.go) |
| Max `AppendEntries` batch | `64` entries | [internal/raft/node.go](internal/raft/node.go) |
| Event bus ring capacity | `2,000` events | [internal/events/bus.go](internal/events/bus.go) |
| WebSocket initial tail replay | `200` events | [internal/server/ws.go](internal/server/ws.go) |

### On-Disk Persistence Format

Each node stores durable state under `<data>/node-<id>/`:

- **`meta.json`** — Atomically replaced (`meta.json.tmp` → `fsync` → `os.Rename`) before voting or starting an election:
  ```json
  {"current_term":2,"voted_for":0}
  ```
- **`log.jsonl`** — Append-only JSON Lines `fsync`ed before acknowledging `AppendEntries` or advancing `commitIndex` (rewritten atomically on conflict truncation):
  ```json
  {"index":1,"term":2,"command":"SET a 1"}
  {"index":2,"term":2,"command":"SET b 2"}
  ```

On restart, `commitIndex`, `lastApplied`, and the in-memory KV map start from `0` and replay entries once the cluster leader re-establishes the commit index. See [docs/design.md](docs/design.md) for concurrency and durability invariants.

## HTTP & WebSocket API

All control endpoints accept and return `application/json` ([internal/server/api.go](internal/server/api.go)):

| Method & Path | Request Body | Description |
| --- | --- | --- |
| `GET /api/state` | — | Returns cluster snapshot (`nodes`, `leader`, `partitions`, `uptime`). |
| `POST /api/command` | `{"command":"SET a 1","node":0}` | Submits a command to `node` (or auto-routes to the leader if `node` is omitted). Returns `200` with `{"index","term","leader"}`, or `409 Conflict` with `{"error":"not_leader","leader":...}` if routed to a non-leader. |
| `POST /api/kill` | `{"node":0}` | Stops node `0` and marks it down in `MemTransport` while preserving its `data/node-0/` files. |
| `POST /api/restart` | `{"node":0}` | Reboots node `0` from its persisted `meta.json` and `log.jsonl`. |
| `POST /api/pause` | `{"node":0,"paused":true}` | Freezes (`true`) or resumes (`false`) node `0`'s tick/RPC processing without dropping transport registration. |
| `POST /api/partition` | `{"groups":[[0,1],[2,3,4]]}` | Applies bidirectional network partitions between groups. Pass `{"groups":[]}` to heal all partitions. |
| `GET /ws` | — | Upgrades to an RFC 6455 WebSocket, replays up to the last 200 buffered events, then streams live `Event` JSON frames. |

### `curl` Examples

```bash
# Inspect current cluster state
curl -s http://localhost:8080/api/state | jq .

# Submit a command to the current leader
curl -s -X POST http://localhost:8080/api/command \
  -H "Content-Type: application/json" \
  -d '{"command":"SET a 1"}'

# Split the cluster into minority {0,1} and majority {2,3,4}
curl -s -X POST http://localhost:8080/api/partition \
  -H "Content-Type: application/json" \
  -d '{"groups":[[0,1],[2,3,4]]}'

# Heal all network partitions
curl -s -X POST http://localhost:8080/api/partition \
  -H "Content-Type: application/json" \
  -d '{"groups":[]}'

# Kill and restart node 0
curl -s -X POST http://localhost:8080/api/kill -H "Content-Type: application/json" -d '{"node":0}'
curl -s -X POST http://localhost:8080/api/restart -H "Content-Type: application/json" -d '{"node":0}'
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

The CI pipeline ([.github/workflows/ci.yml](.github/workflows/ci.yml)) checks `gofmt`, `go vet ./...`, `go build ./...`, and `go test -race -v ./...`:

- **`internal/cluster`** — `TestChaos1000IterationsSafetyAndConvergence` (1,000 randomized partitions, kills, restarts, pauses, and writes verifying Election Safety, Log Matching, Leader Completeness, State-Machine Safety, and post-heal KV convergence) and `TestClusterPartitionKillRestartPauseAndHeal`.
- **`internal/raft`** — Figure 2 `RequestVote` rules, failover elections, conflict truncation, Figure 8 old-term commit exclusion, 50-command convergence & `NotLeaderError` redirects, and simulated crash-before-rename / crash-before-fsync durability tests.
- **`internal/transport`** — Partition validation, bidirectional split/heal, down/pause fault injection.
- **`internal/events`** — Monotonic `seq` assignment and ring-buffer tail replay.
- **`internal/server`** — HTTP control/state endpoint tests and WebSocket tail-replay + live-stream tests.

```bash
go vet ./...
go test -race ./...
```

## Non-Goals

| Out of scope | Why |
| --- | --- |
| Log compaction / snapshots | Biggest time sink in Raft and invisible in short demos; replay-from-zero on restart is intentional here. |
| Cluster membership changes | Joint consensus adds complexity without improving the core election/replication visualization. |
| Pre-Vote, CheckQuorum, leader stickiness | Optimizations that alter or hide raw Figure 2 split-vote and partition behaviors. |
| Linearizable reads (`ReadIndex`) | Write-only commands (`SET`/`DEL`) already prove replication and KV convergence. |
| Real network transport (TCP) | In-process `MemTransport` behind `raft.Transport` keeps startup single-command; TCP is a clean future drop-in. |
| Auth, TLS, metrics, multi-tenancy | Outside the scope of a local consensus teaching lab. |

## Repository Layout

- `cmd/raft-lab/main.go` — CLI flags, cluster startup, graceful `SIGINT`/`SIGTERM` shutdown
- `internal/raft/` — `Node` inbox/tick state machine, Figure 2 RPCs, `FileLogStore`, `StateStore`, `KV`
- `internal/transport/` — `MemTransport` with bidirectional partitions, down/pause, drop/delay
- `internal/cluster/` — Cluster orchestrator and 1,000-step chaos property test
- `internal/events/` — Monotonic sequence ring-buffer `Bus`
- `internal/server/` — HTTP control/state API + stdlib RFC 6455 `/ws` endpoint
- `web/` — Embedded vanilla JS + SVG UI (`index.html`, `app.js`, `style.css`, `embed.go`)
- `docs/design.md` — Concurrency invariants, durability guarantees, and transport seam
- `.github/workflows/ci.yml` — GitHub Actions workflow (`gofmt`, `go vet`, `go build`, `go test -race`)

## Suggested GitHub Topics & License

Topics: `raft`, `distributed-systems`, `consensus`, `golang`, `visualization`, `svg`, `websocket`

Licensed under the [MIT License](LICENSE).
