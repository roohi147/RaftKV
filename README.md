# RaftKV 2.0

[![CI](https://github.com/roohi147/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/roohi147/raftkv/actions/workflows/ci.yml)
![Go Version](https://img.shields.io/badge/Go-1.27.5-00ADD8?logo=go)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

**RaftKV** is a fault-tolerant, strongly consistent (linearizable) distributed key-value database implemented in **Go** on a **from-scratch Raft consensus engine** faithful to Ongaro & Ousterhout's extended Raft paper (Figure 2) and Ongaro's PhD dissertation — backed by a pluggable `storage.Engine` supporting both an `O(1)` copy-on-write B-tree `MemoryEngine` and a custom disk-backed `LSMEngine`, ordered `Scan`/`ScanPrefix` queries, single-entry atomic multi-key transactions, lock-free snapshot capture, resumable `InstallSnapshot` streaming, dynamic RBAC/certificate rotation, and Kubernetes/Helm deployment manifests.

---

## Features

- **Consensus Engine (`internal/raft`):** Single-goroutine event loop owning all Raft state, implementing Figure 2 elections/replication, PreVote (§9.6), CheckQuorum (§4.2.3), election `NoOp` / Figure 8 commit barrier (§5.4.2), fast log backtracking (`ConflictTerm`/`ConflictIndex`), byte- & count-bounded batching and pipelining, resumable chunked `InstallSnapshot` (§7 / Fig. 13), `ReadIndex` (§6.4), `TimeoutNow` leadership transfer (§3.10), and single-server learner-to-voter membership transitions (§4.1).
- **Pluggable Storage Architecture (`internal/wal`, `internal/snapshot`, `internal/storage`, `internal/kv`):**
  - **Consensus WAL (`internal/wal`):** Segmented CRC32C WAL with `always` (default) and 2 ms deferred-fsync `batch` policies, torn-tail recovery truncation vs. strict mid-log corruption refusal, and conflict truncation preserving `HardState`.
  - **Storage Engines (`internal/storage`):** Choose `--storage-engine=memory` (COW B-tree, `O(1)` lock-free snapshots) or `--storage-engine=lsm` (skiplist Memtable, dedicated storage WAL, 4 KiB CRC-block SSTables with sparse index & Bloom filter, atomic `MANIFEST`, refcounted L0->L1 compaction).
  - **Non-Blocking & Resumable Snapshots (`internal/snapshot`, `internal/server`):** `CaptureImmutableSnapshot` (`O(1)` lock-free handle capture) offloads encoding and disk persistence from `applyWorker`; `StagingStore` + `GetSnapshotTransferStatus` resume interrupted chunked transfers from the last durable CRC-verified offset.
  - **Rich KV Semantics:** Linearizable `Put`, `Get`, `Delete`, `CompareAndSwap`, paginated `Scan` & `ScanPrefix` with CRC32C cursors and optional pinned consistent snapshots, single-entry atomic multi-key `Txn` (`IfExists`/`IfValue` + multi-mutation rollback/commit), and `(client_id, seq)` idempotent deduplication.
- **Security & Operations (`internal/security`, `internal/metrics`, `pkg/client`, `cmd/raftkv`, `deploy/`):**
  - TLS 1.3 mTLS (`CertReloader` with live rotation & expiry warnings), dynamic RBAC bearer tokens (`read`/`write`/`admin` roles, RFC3339 expiry, immediate revocation, live reload via watcher or `POST /admin/reload`), per-client rate limits, concurrency caps, and redacted security audit logs.
  - Isolated per-node `prometheus` registry (`raftkv_*` metrics for Raft lag, election duration, AppendEntries failures, snapshot transfers, LSM compaction, and Bloom effectiveness) + Grafana dashboard + Prometheus alert rules.
  - Kubernetes StatefulSet / PDB / Services (`deploy/k8s/`) and Helm chart (`deploy/helm/raftkv/`) alongside 3/5-node Docker Compose topologies (`deploy/compose/`).

---

## Architecture

```mermaid
flowchart LR
    Client["Go SDK / raftkv CLI"] -->|gRPC TLS 1.3 + RBAC Bearer Token| Interceptors["Interceptors: Concurrency, Auth/RBAC, Rate Limit, Audit, Metrics"]
    Interceptors --> KV["KVService / AdminService (Put, Get, CAS, Scan, Txn, Backup)"]
    KV -->|Propose / ReadIndex| Raft["Raft Event Loop (Single Goroutine)"]
    Raft -->|ApplyMsg| Apply["Apply Worker -> kv.Store -> storage.Engine (Memory | LSM)"]
    Raft -->|WALStorage| WAL["Raft CRC32C WAL + Atomic Snapshots + Resumable Staging"]
    Raft <-->|gRPC RaftService / SimNet| Peers["Peer Nodes (AppendEntries, RequestVote, PreVote, InstallSnapshot, TimeoutNow)"]
    AdminHTTP["Admin HTTP :9001 (/healthz, /readyz, /metrics, /admin/certs, /admin/reload, /debug/pprof)"] --> KV
```

See [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md), [docs/STORAGE_ENGINE.md](./docs/STORAGE_ENGINE.md), [docs/TRANSACTIONS.md](./docs/TRANSACTIONS.md), [docs/SNAPSHOT_TRANSFER.md](./docs/SNAPSHOT_TRANSFER.md), [docs/SECURITY.md](./docs/SECURITY.md), and [docs/OPERATIONS.md](./docs/OPERATIONS.md).

---

## Quick Start

### 1. Run End-to-End Failover Demo (`make demo`)

Requires Go (`1.27.5+`) on Linux, macOS, or Windows WSL2 Ubuntu:

```bash
make demo
```

### 2. Docker Compose (Local Multi-Container Simulation)

```bash
docker compose -f deploy/compose/docker-compose.3node.yml up --build -d
# Client gRPC ports: localhost:8001..8003 | Prometheus: :9090 | Grafana: :3000
```

### 3. Kubernetes / Helm

```bash
# Customize secrets from deploy/k8s/secret-example.yaml, then apply:
kubectl apply -k deploy/k8s
# Or deploy via Helm:
helm upgrade --install raftkv deploy/helm/raftkv -n raftkv --create-namespace
```

### 4. CLI Examples (`bin/raftkv`)

```bash
make build

# Development mode (--insecure-dev) against local or Docker Compose cluster
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev put acct:1 "100"
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev get acct:1
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev scan-prefix acct: --limit 50 --consistent-snapshot
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev txn --if acct:1=100 --put acct:1=70 --put acct:2=130
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --admin-addr 127.0.0.1:9001 --insecure-dev storage-stats
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --admin-addr 127.0.0.1:9001 --insecure-dev replication-status
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --admin-addr 127.0.0.1:9001 --insecure-dev health
./bin/raftkv --addrs 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 --insecure-dev backup -o cluster.snap
./bin/raftkv verify-backup -f cluster.snap
```

---

## Configuration (`internal/config`)

Precedence: **CLI flags > environment variables (`RAFTKV_*`) > YAML file (`--config`) > defaults**.

| Field | Default | Notes |
|---|---|---|
| `node_id` | required | Unique cluster member ID (e.g. `n1`) |
| `raft_addr` / `client_addr` / `admin_addr` | `:7001` / `:8001` / `:9001` | Peer gRPC, Client/Admin gRPC, HTTP admin endpoints |
| `peers` / `client_peers` | `peers` req on bootstrap | `id=host:port` cluster addresses and `LeaderHint` advertise list |
| `data_dir` / `bootstrap` | `./data/<node_id>` / `false` | State directory; `false` boots passive until joined via `add-node` |
| `storage_engine` | `memory` | `memory` (COW B-tree) or `lsm` (disk-backed LSM-tree) |
| `lsm_memtable_bytes` / `lsm_compaction_trigger` | `4MiB` / `4` | Active memtable rotation threshold and L0 SSTable compaction trigger |
| `lsm_bloom_fp_rate` / `lsm_sync_wal` | `0.01` / `true` | Bloom filter false-positive target and LSM WAL fsync |
| `heartbeat_interval` / `election_timeout_min..max` | `50ms` / `300ms..600ms` | Election timeout must be ≥ `5× heartbeat_interval` |
| `snapshot_threshold` / `snapshot_retain` | `10000` / `2` | Auto-snapshot interval and retained snapshot count |
| `wal_segment_size` / `fsync` | `64MiB` / `always` | WAL segment size and `always` vs `batch` (2 ms delay) policy |
| `max_append_entries` / `max_append_bytes` | `512` / `1MiB` | Replication batch caps (always sends >= 1 entry) |
| `raft_rpc_timeout` / `raft_append_timeout` | `120ms` / `2s` | Heartbeat/vote timeout vs. entry-carrying append timeout |
| `snapshot_progress_timeout` / `snapshot_install_timeout` | `10s` / `60s` | Per-chunk progress watchdog and follower install save deadline |
| `max_key_bytes` / `max_value_bytes` / `request_timeout` | `1024` / `1MiB` / `5s` | API payload bounds and default client RPC deadline |
| `tls.*` (`reload_interval`, `expiry_warn_window`) | `true` (`30s`, `720h`) | TLS 1.3 mTLS with hot rotation & expiry monitoring (`--insecure-dev` disables) |
| `auth.*` (`token_file`, `token_reload_interval`, `protect_admin_http`, `rate_limit_*`, `max_concurrent_*`) | `5s` reload, `false` | RBAC tokens (`read`/`write`/`admin`), expiry/revocation, HTTP protection, and overload limits |

---

## Benchmarks & Profiling

All benchmarks ran on localhost loopback TCP in WSL2 Ubuntu (Intel Core i7-1165G7, 8 GB RAM, 477 GB NVMe SSD). Full methodology, 24-cell matrix, 64 MiB before/after snapshot results, Memory vs LSM comparison, compaction under load, recovery durations, and raw files live in [docs/BENCHMARKS.md](./docs/BENCHMARKS.md), [docs/bench/](./docs/bench/), and [docs/benchmark-results/](./docs/benchmark-results/).

### RaftKV 2.0 MemoryEngine vs. LSMEngine (3-Node, 12 Clients, `fsync=always`, 3-Run Median)

| Workload | Memory Median (ops/s) | Memory p50 / p99 (ms) | LSM Median (ops/s) | LSM p50 / p99 (ms) |
|---|---:|---:|---:|---:|
| Random Write | 5,849.6 | 1.82 / 5.36 | 4,708.3 | 2.06 / 9.98 |
| Sequential Write | 6,977.9 | 1.57 / 4.12 | 5,997.1 | 1.78 / 5.81 |
| Random Read (`ReadIndex`) | 10,246.2 | 1.12 / 3.95 | 9,765.3 | 1.11 / 3.54 |
| Sequential Read (`ReadIndex`) | 10,314.6 | 1.10 / 2.74 | 9,609.5 | 1.14 / 3.27 |
| Mixed 50/50 | 8,746.5 | 1.25 / 3.26 | 7,260.2 | 1.44 / 4.79 |
| Range Scan (`limit=50`) | 8,402.2 | 1.30 / 3.87 | 2,331.3 | 4.78 / 12.70 |
| Prefix Scan (`limit=50`) | 8,063.0 | 1.30 / 4.43 | 2,921.9 | 3.91 / 9.41 |
| Atomic 3-Key Txn | 5,030.1 | 2.08 / 7.22 | 5,534.2 | 1.97 / 5.84 |

- **Compaction Under Load (`64 KiB` memtable, `trigger=2`):** `4,444.6 ops/s` (`p50=2.32 ms`, `0 errors`) while executing `260` L0->L1 compactions.
- **Lock-Free Snapshot Capture:** `205.5 ns/op` (`136 B/op`) vs. `3,689,531 ns/op` synchronous encode at 5,000 keys; cold 3-node recovery: `556 ms` (`memory`) / `644 ms` (`lsm`).
- **Event-Loop Batching (`Phase 11`) & Async Snapshots (`fix/robustness`):** Coalescing queued proposals lifted 16-client `batch` writes **+294.8%** vs. earlier unbatched code (`371.8 -> 1,467.9 ops/s`); moving `SaveSnapshot` off the Raft loop lifted 64 MiB large-state writes **+66.0%** (`102.4 -> 170.0 ops/s`) and cut median p99.9 latency **-47.4%** (`5,959.68 -> 3,137.53 ms`).

---

## Testing Strategy

- **Unit & Fault-Injected Raft Simulation (`internal/raft`, `internal/storage`, `internal/snapshot`, `internal/wal`, `internal/kv`, `internal/security`, `internal/server`):** All tests run under `-race` with `goleak.VerifyTestMain`, `FakeClock`, `SimNet`, seeded fault injection (`RAFTKV_SEED`), and crash-point simulation.
- **Linearizability Verification (`test/linearizability`):** Real multi-process clusters with `SIGKILL`, TCP partition & latency proxy, snapshot compaction, uncertain timeout modeling, and Porcupine checking for both single-key (`Put`/`Get`/`Delete`/`CAS`, 20 chaos runs × 1,080 ops verified) and multi-key (`Put`/`Delete`/`Scan`/`ScanPrefix`/conditional `Txn`) workloads.
- **Native Fuzzing:** 9 fuzz targets covering WAL records, snapshot headers, staging metadata, SSTable blocks, sparse indexes, Bloom filters, manifests, protobuf commands, and scan tokens.

---

## Known Limitations

- **Single Raft group (no sharding / Multi-Raft):** Writes scale up to a single consensus group's leader capacity rather than partitioning key ranges across multiple Raft groups; cross-shard distributed transactions (2PC across shards) are not implemented.
- **No leader leases or follower reads:** Linearizable reads always verify leadership via a `ReadIndex` heartbeat quorum round.
- **Bounded single-entry transaction size:** Atomic `Txn` requests are capped (`max_txn_conditions=64`, `max_txn_ops=64`) to fit within one replicated Raft entry.
- **Same-machine benchmark environment:** All reported measurements ran on one host (WSL2 loopback TCP); real multi-AZ network RTT and dedicated hardware NVMe `fsync` latencies will differ.
- **Single-host Docker Compose & environment-dependent cluster deployment:** `deploy/compose` containers share one host machine; cross-machine fault isolation requires multi-node Kubernetes (`deploy/k8s` or `deploy/helm/raftkv`) with `podAntiAffinity`. Where `docker`, `kubectl`, and `helm` are not installed on the build host, deployment manifests are verified via YAML/JSON/config validation rather than live cluster deployment.

## Future Work

- Multi-Raft horizontal range sharding with range splitting/merging and cross-shard distributed transactions
- Clock-bounded leader leases and safe follower reads
- Vectorized/pipelined SSTable block caches for high-throughput LSM range scans

## References

1. Diego Ongaro & John Ousterhout, *"In Search of an Understandable Consensus Algorithm (Extended Version)"*, USENIX ATC 2014.
2. Diego Ongaro, *"Consensus: Bridging Theory and Practice"*, PhD Dissertation, Stanford University, 2014.
3. Anish Athalye, *"Porcupine: A Fast Linearizability Checker in Go"*, 2017.
