# RaftKV

[![CI](https://github.com/roohi147/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/roohi147/raftkv/actions/workflows/ci.yml)
![Go Version](https://img.shields.io/badge/Go-1.27.5-00ADD8?logo=go)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

**RaftKV** is a fault-tolerant, strongly consistent (linearizable) distributed key-value store implemented in **Go** with a **from-scratch Raft consensus engine** faithful to Ongaro & Ousterhout's extended Raft paper (Figure 2) and Ongaro's PhD dissertation — backed by a custom CRC32C segmented write-ahead log (WAL), atomic snapshot store, idempotent retry sessions, TLS 1.3 mTLS, and Prometheus observability.

---

## Features

- **Consensus Engine (`internal/raft`):** Single-goroutine event loop owning all Raft state, implementing Figure 2 elections/replication, PreVote (§9.6), CheckQuorum (§4.2.3), election `NoOp` / Figure 8 commit barrier (§5.4.2), fast log backtracking (`ConflictTerm`/`ConflictIndex`), byte- & count-bounded batching and pipelining, chunked `InstallSnapshot` (§7 / Fig. 13), `ReadIndex` (§6.4), `TimeoutNow` leadership transfer (§3.10), and single-server learner-to-voter membership transitions (§4.1).
- **Custom Storage (`internal/wal`, `internal/snapshot`, `internal/kv`):** Segmented CRC32C WAL with `always` (default) and 2 ms deferred-fsync `batch` policies, torn-tail recovery truncation vs. strict mid-log corruption refusal, conflict truncation preserving `HardState`, serialized atomic `*.tmp -> fsync -> rename -> fsync(dir)` snapshots with fallback recovery, and deterministic KV state machine (`Put`, `Get`, `Delete`, `CompareAndSwap`) with `(client_id, seq)` deduplication expired via replicated leader timestamps.
- **Client & Operations (`pkg/client`, `cmd/raftkv`, `internal/server`, `internal/metrics`, `internal/security`):** Automatic leader discovery + `LeaderHint` following, full-jitter exponential backoff retries reusing `(client_id, seq)`, TLS 1.3 mTLS + constant-time bearer token auth, structured `slog` JSON logs with `node_id`/`term`/`role`/`request_id`, `/healthz`, `/readyz`, `/debug/pprof/`, 13 `raftkv_*` Prometheus metrics at `/metrics`, graceful `<10 s` shutdown via leadership transfer, and streaming `Backup` + `--restore`.

---

## Architecture

```mermaid
flowchart LR
    Client["Go Client / raftkv CLI"] -->|gRPC TLS 1.3 + Bearer Token| Interceptors["Interceptors: Recovery, Auth, Metrics, Logging"]
    Interceptors --> KV["KVService / AdminService"]
    KV -->|Propose / ReadIndex| Raft["Raft Event Loop (Single Goroutine)"]
    Raft -->|ApplyMsg| Apply["Apply Worker -> kv.Store + Dedup Table"]
    Raft -->|WALStorage| WAL["Segmented CRC32C WAL + Atomic Snapshots"]
    Raft <-->|gRPC RaftService / SimNet| Peers["Peer Nodes (AppendEntries, RequestVote, PreVote, InstallSnapshot, TimeoutNow)"]
    AdminHTTP["Admin HTTP :9001 (/healthz, /readyz, /metrics, /debug/pprof)"] --> KV
```

### Linearizable Write & Read Flow

```mermaid
sequenceDiagram
    participant C as Client (pkg/client)
    participant L as Leader (KVService + Raft)
    participant F as Follower Quorum
    participant W as Leader WAL & kv.Store

    Note over C,W: Linearizable Put(k, v) with (client_id, seq)
    C->>L: Put(k, v, client_id, seq)
    L->>W: Append WAL batch + fsync
    par Replicate to followers
        L->>F: AppendEntries(entries, leaderCommit)
        F->>F: Persist WAL + fsync -> reply MatchIndex
    end
    L->>L: Quorum matched & currentTerm -> commitIndex++
    L->>W: applyWorker -> kv.Store.Apply (updates data + dedup)
    L-->>C: PutResponse{Deduplicated}

    Note over C,W: Linearizable Get(k) via ReadIndex
    C->>L: Get(k)
    L->>F: Heartbeat Quorum Round (confirm current leader)
    F-->>L: Term ack (>= majority)
    L->>W: Wait appliedIdx >= max(commitIndex, noOpIndex)
    L-->>C: GetResponse{Value, Found}
```

---

## Quick Start

### 1. Run End-to-End Failover Demo (`make demo`)

Requires Go (`1.27.5+`) on Linux, macOS, or Windows WSL2 Ubuntu:

```bash
make demo
```

This builds the binaries, launches a 3-node local cluster, writes 1,000 keys, kills the leader with `SIGKILL`, waits for automatic failover, reads back all 1,000 keys linearly, and restarts the killed node until it catches up.

### 2. Docker Compose (3-Node / 5-Node + Prometheus + Grafana)

```bash
docker compose -f deploy/compose/docker-compose.3node.yml up --build -d
# Client gRPC ports: localhost:8001..8003 | Prometheus: :9090 | Grafana: :3000
```

### 3. CLI Examples (`bin/raftkv`)

```bash
make build

# Generate local CA, node certs, client cert, and tokens.txt (for TLS mode)
./scripts/gen-certs.sh ./certs

# Development mode (--insecure-dev) against local or Docker Compose cluster
# Pass all cluster addresses so client retries survive any single-node (including n1) crash:
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev put greeting "hello raft"
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev get greeting
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev cas greeting "hello raft" "v2"
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev --json status
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev members
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev transfer-leader n2
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev backup -o cluster.snap

# Joining a fresh 4th node (starts passive as a learner when --bootstrap=false, then promoted via add-node)
./bin/raftkv-server --node-id n4 --raft-addr 127.0.0.1:7004 --client-addr 127.0.0.1:8004 \
  --admin-addr 127.0.0.1:9004 --peers n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003,n4=127.0.0.1:7004 \
  --client-peers n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003,n4=127.0.0.1:8004 \
  --data-dir ./data/n4 --insecure-dev
./bin/raftkv --addrs 127.0.0.1:8001 --insecure-dev add-node n4 127.0.0.1:7004

# Restore backup into a fresh standalone node
./bin/raftkv-server --node-id n1 --raft-addr 127.0.0.1:7001 --client-addr 127.0.0.1:8001 \
  --admin-addr 127.0.0.1:9001 --peers n1=127.0.0.1:7001 --data-dir ./data/restored \
  --restore cluster.snap --insecure-dev
```

---

## Configuration (`internal/config`)

Precedence order: **CLI flags > environment variables (`RAFTKV_*`) > YAML file (`--config`) > defaults**.

| Field | Default | Notes |
|---|---|---|
| `node_id` | required | Unique cluster member ID (e.g. `n1`) |
| `raft_addr` | `:7001` | Peer-to-peer Raft gRPC address |
| `client_addr` | `:8001` | Client KV & Admin gRPC address |
| `admin_addr` | `:9001` | HTTP `/metrics`, `/healthz`, `/readyz`, `/debug/pprof/` |
| `peers` | required if `bootstrap` | Comma-separated or YAML list of `id=host:port` Raft addresses |
| `client_peers` | optional | Comma-separated or YAML list of `id=host:port` client addresses populated in `LeaderHint` |
| `data_dir` | `./data/<node_id>` | WAL segments + snapshots |
| `bootstrap` | `false` | Set `true` for initial cluster formation; fresh nodes with `false` start passive (`learner`) until joined via `add-node` |
| `heartbeat_interval` | `50ms` | Leader heartbeat tick |
| `election_timeout_min` / `_max` | `300ms` / `600ms` | Randomized per election; must be ≥ `5× heartbeat_interval` |
| `snapshot_threshold` | `10000` | Applied entries between automatic snapshots |
| `snapshot_retain` | `2` | Retains newest `N` snapshots on disk |
| `wal_segment_size` | `64MiB` | WAL rotation threshold (`67108864`) |
| `fsync` | `always` | `always` (recommended) or `batch` (2 ms delayed-fsync window) |
| `max_append_entries` | `512` | Max entries per `AppendEntries` RPC |
| `max_append_bytes` | `1MiB` | Target byte ceiling (`1048576`) per `AppendEntries` batch (always sends `>= 1` entry) |
| `max_inflight_appends` | `64` | Per-follower pipelining limit |
| `raft_rpc_timeout` | `120ms` | Timeout for heartbeats and vote RPCs |
| `raft_append_timeout` | `2s` | Timeout for `AppendEntries` RPCs carrying log entries |
| `snapshot_progress_timeout` | `10s` | Max idle gap between accepted `InstallSnapshot` chunks before cancelling |
| `snapshot_install_timeout` | `60s` | Max wait for a follower to save a snapshot after the final chunk |
| `request_timeout` | `5s` | Default client request deadline |
| `max_key_bytes` / `max_value_bytes` | `1024` / `1MiB` | Enforced with `InvalidArgument` |
| `tls.enabled` | `true` | Disabled only via explicit `--insecure-dev` |
| `tls.ca_file`, `cert_file`, `key_file` | — | TLS 1.3 mTLS certificates |
| `auth.token_file` | — | Line-delimited bearer tokens |
| `log_level` / `log_format` | `info` / `json` | `text` allowed for local dev |

---

## Benchmarks & Profiling

Measured using `bin/raftkv-bench` across **3 runs per scenario** (`16` concurrent clients, `500` keys, loopback gRPC in WSL2 Ubuntu on Intel i7-1165G7, 8 GB RAM). Full 24-row median/range matrix, 64 MiB large-state before/after results, raw logs in [docs/bench/](./docs/bench/), and methodology caveats live in [docs/BENCHMARKS.md](./docs/BENCHMARKS.md).

### Highlighted Scenarios (3-Run Median and Min–Max Range)

| Scenario | Errors (3 runs) | Throughput Median (Min–Max ops/s) | p50 Median (ms) | p95 Median (ms) | p99 Median (ms) | p99.9 Median (ms) |
|---|---:|---:|---:|---:|---:|---:|
| 3n / 95r5w / 4096B / always | 0 | 7621.9 (6194.3–8266.8) | 1.74 | 4.41 | 8.15 | 17.21 |
| 3n / 95r5w / 128B / always | 0 | 5330.3 (5108.9–7459.0) | 2.18 | 7.55 | 12.58 | 29.47 |
| 3n / 50r50w / 128B / always | 0 | 3086.0 (2386.2–3467.3) | 4.25 | 11.37 | 17.71 | 41.66 |
| 3n / 100w / 128B / always | 0 | 2084.3 (997.2–2093.5) | 6.31 | 17.45 | 32.35 | 50.11 |
| 3n / 100w / 128B / batch | 0 | 1458.0 (1330.5–1694.6) | 10.98 | 14.80 | 20.18 | 27.17 |
| 5n / 95r5w / 128B / always | 0 | 3580.4 (2277.7–5891.1) | 3.41 | 10.69 | 19.47 | 33.57 |

### `pprof` & Robustness Optimization Summary

- **Event-loop coalescing (`Phase 11`):** Coalescing queued client proposals (`dispatchInbound` -> `handleProposeBatch`) and `ReadIndex` bursts in the Raft event loop eliminated single-entry WAL sync serialization (`16 × 2 ms` serial waits), raising 16-client 3-node 128 B `batch` write throughput from **371.8 to 1,467.9 ops/s (+294.8% vs. this project's own earlier unbatched version)** and lowering median latency from **44.67 ms to 11.13 ms (-75.1%)**.
- **Async snapshot persistence (`fix/robustness`):** Offloading `SaveSnapshot` off the Raft event loop raised 64 MiB large-state 3-run median write throughput from **102.4 to 170.0 ops/s (+66.0%)** and cut median p99.9 tail latency from **5,959.68 ms to 3,137.53 ms (-47.4%)**. See [docs/POSTMORTEMS.md](./docs/POSTMORTEMS.md).

---

## Design Decisions & Testing Strategy

- **Design Rationale & Postmortems:** See [docs/DESIGN_DECISIONS.md](./docs/DESIGN_DECISIONS.md) (9 ADRs covering Go, single-goroutine Raft, WAL, fsync policies, PreVote/CheckQuorum, ReadIndex, learners, gRPC, and dedup sessions), [docs/POSTMORTEMS.md](./docs/POSTMORTEMS.md), and [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md).
- **Seeded Fault Injection (`internal/raft`, `SimNet`):** Drop, delay, reorder, duplicate, and asymmetric partitions verified with **`-race -count=50`** (plus `FakeClock` timer tests) and `goleak.VerifyTestMain`.
- **Chaos & Linearizability (`test/chaos`, `test/linearizability`):** Continuous 30-second multi-node WAL+Snapshot churn under packet loss plus **20 real-process chaos runs (`-long-chaos`, 1,080 ops/run) with leader `SIGKILL`s, symmetric TCP network partitions, and uncertain timed-out operations checked with Porcupine** across concurrent `Put`/`Get`/`Delete`/`CAS` workers.
- **Native Fuzzing:** `FuzzDecodeRecord` (`internal/wal`, 60s) and `FuzzDecodeHeader` (`internal/snapshot`, 60s) with 0 crashes.
- **Verified Coverage & Quality Gates:** `golangci-lint` (0 issues), `go vet` clean, `govulncheck` (0 affected vulnerabilities), `internal/raft` **82.6%**, `internal/kv` **89.7%**, `internal/wal` **83.3%**, `internal/snapshot` **78.6%**, `internal/config` **80.3%**, `internal/metrics` **100.0%**.

---

## Known Limitations

- **Single Raft group (no sharding):** Writes scale up to a single consensus group's leader capacity rather than partitioning ranges across multiple Raft groups (Multi-Raft).
- **In-memory state machine:** `kv.Store` keeps all active keys and client dedup entries in RAM, bounded by available host memory (WAL + snapshots provide durability, not larger-than-RAM disk storage).
- **Point operations only:** Exposes `Put`, `Get`, `Delete`, and `CompareAndSwap`; range scans (`Scan`) and multi-key transactions are not implemented.
- **No leader leases or follower reads:** Linearizable reads always execute via leader `ReadIndex` heartbeats rather than clock-bounded leader leases or follower reads.
- **Non-resumable snapshot transfers:** An interrupted `InstallSnapshot` transfer restarts from chunk offset 0 after a `snapshot_progress_timeout` stall rather than resuming mid-stream.
- **Synchronous periodic snapshot encode on `applyWorker`:** Background disk `SaveSnapshot` no longer blocks the Raft consensus loop, though `applyWorker` still blocks subsequent state-machine applies while encoding & awaiting periodic snapshots.
- **Same-machine benchmarks:** All benchmark figures were measured on loopback TCP on one host (WSL2 `/tmp` and `/var/tmp`), which understates WAN/cross-AZ network RTT and dedicated hardware NVMe `fsync` behavior.

## Future Work

- Multi-Raft range partitioning with a placement coordinator shard
- Disk-backed B-tree / LSM storage engine with ordered `Scan(start, end)` range queries and multi-key transactions
- Lease-based reads / follower reads using bounded clock uncertainty
- Resumable chunked `InstallSnapshot` offsets across transient disconnects

## References

1. Diego Ongaro & John Ousterhout, *"In Search of an Understandable Consensus Algorithm (Extended Version)"*, USENIX ATC 2014.
2. Diego Ongaro, *"Consensus: Bridging Theory and Practice"*, PhD Dissertation, Stanford University, 2014.
3. Anish Athalye, *"Porcupine: A Fast Linearizability Checker in Go"*, 2017.
