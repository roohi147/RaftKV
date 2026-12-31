# RaftKV

[![CI](https://github.com/roohi147/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/roohi147/raftkv/actions/workflows/ci.yml)
![Go Version](https://img.shields.io/badge/Go-1.27.5-00ADD8?logo=go)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

RaftKV is a distributed key-value store written in Go, built on a Raft implementation written from scratch. It keeps data available and consistent when servers crash or lose contact, as long as a majority is still running.

![Terminal recording: a 3-node cluster loses its leader, elects a new one, keeps all 100 keys, and the old node catches up](./docs/images/leader-failure-demo.gif)

*A real run of `demos/leader-failure/run-all.sh`, with pauses added for readability: the leader is killed with `SIGKILL`, a new leader is elected, all committed keys are still readable, and the old node rejoins and catches up.*

---

## Features

- **Consensus Engine (`internal/raft`):** Single-goroutine event loop owning all Raft state, implementing Figure 2 elections/replication, PreVote (§9.6), CheckQuorum (§4.2.3), election `NoOp` / Figure 8 commit barrier (§5.4.2), fast log backtracking (`ConflictTerm`/`ConflictIndex`), byte- & count-bounded batching and pipelining, bounded keepalive heartbeats during large `AppendEntries`/`InstallSnapshot` transfers, `ReadIndex` (§6.4), `TimeoutNow` leadership transfer (§3.10), and single-server learner-to-voter membership transitions (§4.1).
- **Pluggable Storage Architecture (`internal/wal`, `internal/snapshot`, `internal/storage`, `internal/kv`):**
  - **Consensus WAL (`internal/wal`):** Segmented CRC32C WAL with `always` (default) and 2 ms deferred-fsync `batch` policies, torn-tail recovery truncation vs. strict mid-log corruption refusal, single-allocation `EncodeEntryRecord`, and conflict truncation preserving `HardState`.
  - **Storage Engines (`internal/storage`):** Choose `--storage-engine=memory` (COW B-tree, `O(1)` lock-free snapshots) or `--storage-engine=lsm` (skiplist Memtable, dedicated storage WAL, 4 KiB CRC-block SSTables with sparse index & Bloom filter, atomic `MANIFEST`, refcounted L0->L1 compaction).
  - **Non-Blocking & Resumable Snapshots (`internal/snapshot`, `internal/server`):** `CaptureImmutableSnapshot` (`O(1)` lock-free handle capture) offloads encoding and disk persistence from `applyWorker`; `StagingStore` + `GetSnapshotTransferStatus` resume interrupted chunked transfers from the last durable CRC-verified offset.
  - **Rich KV Semantics:** Linearizable `Put`, `Get`, `Delete`, `CompareAndSwap`, paginated `[start, end)` `Scan` & `ScanPrefix` with CRC32C cursors and optional pinned consistent snapshots, single-entry atomic multi-key `Txn` (`IfExists`/`IfValue` + multi-mutation rollback/commit), and `(client_id, seq)` idempotent deduplication.
- **Security & Operations (`internal/security`, `internal/metrics`, `pkg/client`, `cmd/raftkv`, `deploy/`):**
  - Enforced TLS 1.3 mTLS (`CertReloader` with live rotation & expiry warnings), dynamic RBAC bearer tokens (`read`/`write`/`admin` roles, RFC3339 expiry, immediate revocation, live reload via watcher or `POST /admin/reload`), per-client rate limits, concurrency caps, and redacted security audit logs (`govulncheck` clean).
  - Isolated per-node Prometheus registry (`raftkv_*` metrics) + Grafana dashboard + Prometheus alert rules.
  - Kubernetes StatefulSet / PDB / Services (`deploy/k8s/`) and Helm chart (`deploy/helm/raftkv/`) alongside 3/5-node Docker Compose stacks (`deploy/compose/`).

---

## Architecture & Component Responsibilities

```mermaid
flowchart LR
    Client["Go SDK / raftkv CLI"] -->|gRPC TLS 1.3 + RBAC Bearer Token| Interceptors["Interceptors: Concurrency, Auth/RBAC, Rate Limit, Audit, Metrics"]
    Interceptors --> KV["KVService / AdminService (Put, Get, CAS, Scan, Txn, Backup)"]
    KV -->|Propose / ReadIndex / Membership| Raft["Raft Event Loop (Single Goroutine)"]
    Raft -->|ApplyMsg| Apply["Apply Worker -> kv.Store -> storage.Engine (Memory | LSM)"]
    Raft -->|WALStorage| WAL["Raft CRC32C WAL + Atomic Snapshots + Resumable Staging"]
    Raft <-->|gRPC RaftService / SimNet| Peers["Peer Nodes (AppendEntries, RequestVote, PreVote, InstallSnapshot, TimeoutNow)"]
    AdminHTTP["Admin HTTP :9001 (/healthz, /readyz, /metrics, /admin/certs, /admin/reload, /debug/pprof)"] --> KV
```

| Package | Primary Responsibility |
|---|---|
| `internal/raft` | Single-goroutine Raft state machine, elections, replication, ReadIndex, membership, log compaction |
| `internal/wal` | Segmented consensus WAL (`HardState`, entries, snapshot markers), CRC32C, torn-tail truncation |
| `internal/snapshot` | Atomic snapshots (`.tmp -> fsync -> rename -> dir fsync`) and persistent resumable `StagingStore` |
| `internal/storage` | `Engine` abstraction: `MemoryEngine` (COW B-tree) and disk-backed `LSMEngine` (Memtable/WAL/SSTables/Bloom) |
| `internal/kv` | Replicated KV state machine, `(client_id, seq)` dedup table, deterministic session expiry, atomic `Txn` |
| `internal/server` | gRPC `KVService`/`AdminService`, `NodeRuntime`, `applyWorker`, HTTP admin & readiness gates |
| `internal/security` | TLS 1.3 mTLS `CertReloader`, YAML RBAC `TokenStore`, rate/concurrency limiters, audit logger |
| `internal/transport` & `internal/clock` | Peer gRPC transport (`4/8 MiB` HTTP/2 windows, progress-watched streaming) + `SimNet` / `FakeClock` |
| `pkg/client`, `cmd/raftkv`, `cmd/raftkv-bench` | Retry-safe leader-discovering Go client, Cobra CLI, HdrHistogram multi-workload load generator |

Detailed component diagrams plus write, ReadIndex read, and node crash-recovery sequence flows live in [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md).

---

## Prerequisites & Local Setup

- **OS:** Linux, macOS, or **Windows 11 with WSL2 (Ubuntu)**
- **Go:** `1.27.5` or later stable release (`CGO_ENABLED=0` compatible; `-race` requires standard toolchain support)
- **Optional tooling:** `golangci-lint`, `gofumpt`, `goimports`, `govulncheck`, `buf`, `docker`, `kubectl`, `helm`

```bash
git clone https://github.com/roohi147/raftkv.git
cd raftkv

# Format/lint, build ./bin/{raftkv-server,raftkv,raftkv-bench}, and run full race-enabled tests
make lint
make build
go test -race ./...
```

---

## Running a Three-Node Cluster

### Option A: Automated Failover Demos (`make demo` & `demos/leader-failure`)

Builds binaries, launches a 3-node local cluster, writes deterministic keys, kills the dynamically detected leader with `SIGKILL`, verifies election failover and linearizable read availability, restarts the crashed node, verifies catch-up, and cleans up all processes:

```bash
make demo
# Or run the modular step-by-step demonstration:
bash demos/leader-failure/run-all.sh
```
See [docs/DEMO_GUIDE.md](./docs/DEMO_GUIDE.md).

### Option B: Manual Three-Terminal Local Cluster (`--insecure-dev`)

Run each node in its own terminal (using `--storage-engine=lsm` or `memory`):

```bash
# Terminal 1 (n1)
./bin/raftkv-server --node-id=n1 --raft-addr=127.0.0.1:7001 --client-addr=127.0.0.1:8001 --admin-addr=127.0.0.1:9001 \
  --peers=n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003 \
  --client-peers=n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003 \
  --data-dir=/tmp/raftkv/n1 --bootstrap --storage-engine=lsm --insecure-dev

# Terminal 2 (n2)
./bin/raftkv-server --node-id=n2 --raft-addr=127.0.0.1:7002 --client-addr=127.0.0.1:8002 --admin-addr=127.0.0.1:9002 \
  --peers=n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003 \
  --client-peers=n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003 \
  --data-dir=/tmp/raftkv/n2 --bootstrap --storage-engine=lsm --insecure-dev

# Terminal 3 (n3)
./bin/raftkv-server --node-id=n3 --raft-addr=127.0.0.1:7003 --client-addr=127.0.0.1:8003 --admin-addr=127.0.0.1:9003 \
  --peers=n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003 \
  --client-peers=n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003 \
  --data-dir=/tmp/raftkv/n3 --bootstrap --storage-engine=lsm --insecure-dev
```

### CLI Examples (`./bin/raftkv`)

```bash
ADDRS=127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003

./bin/raftkv --addrs "$ADDRS" --insecure-dev put acct:1 "100"
./bin/raftkv --addrs "$ADDRS" --insecure-dev get acct:1
./bin/raftkv --addrs "$ADDRS" --insecure-dev scan-prefix acct: --limit 50 --consistent-snapshot
./bin/raftkv --addrs "$ADDRS" --insecure-dev txn --if acct:1=100 --put acct:1=70 --put acct:2=130
./bin/raftkv --addrs "$ADDRS" --admin-addr 127.0.0.1:9001 --insecure-dev storage-stats
./bin/raftkv --addrs "$ADDRS" --admin-addr 127.0.0.1:9001 --insecure-dev replication-status
./bin/raftkv --addrs "$ADDRS" --admin-addr 127.0.0.1:9001 --insecure-dev health
./bin/raftkv --addrs "$ADDRS" --insecure-dev backup -o cluster.snap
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
| `heartbeat_interval` / `election_timeout_min..max` | `50ms` / `300ms..600ms` | Election timeout must be >= `5x heartbeat_interval` |
| `snapshot_threshold` / `snapshot_retain` | `10000` / `2` | Auto-snapshot interval and retained snapshot count |
| `wal_segment_size` / `fsync` | `64MiB` / `always` | WAL segment size and `always` vs `batch` (2 ms delay) policy |
| `max_append_entries` / `max_append_bytes` | `512` / `1MiB` | Replication batch caps (always sends >= 1 entry) |
| `raft_rpc_timeout` / `raft_append_timeout` | `120ms` / `2s` | Heartbeat/vote timeout vs. entry-carrying append timeout |
| `snapshot_progress_timeout` / `snapshot_install_timeout` | `10s` / `60s` | Per-chunk progress watchdog and follower install save deadline |
| `max_key_bytes` / `max_value_bytes` / `request_timeout` | `1024` / `1MiB` / `5s` | API payload bounds and default client RPC deadline |
| `tls.*` (`reload_interval`, `expiry_warn_window`) | `true` (`30s`, `720h`) | TLS 1.3 mTLS with hot rotation & expiry monitoring (`--insecure-dev` disables) |
| `auth.*` (`token_file`, `token_reload_interval`, `protect_admin_http`, `rate_limit_*`, `max_concurrent_*`) | `5s` reload, `false` | RBAC tokens (`read`/`write`/`admin`), expiry/revocation, HTTP protection, and overload limits |

---

## Deployment Readiness

Deployment artifacts are organized across [deploy/docker](./deploy/docker), [deploy/compose](./deploy/compose), [deploy/k8s](./deploy/k8s), [deploy/helm/raftkv](./deploy/helm/raftkv), [deploy/prometheus](./deploy/prometheus), and [deploy/grafana](./deploy/grafana). Verification status:

1. **Tested Live:**
   - `make demo` (local multi-process 3-node cluster, 1,000 keys, `SIGKILL` failover, rejoin catch-up).
   - `test/linearizability` (real child processes, `SIGKILL`, TCP partition & delay proxy, snapshots, Porcupine model checks).
   - `scripts/bench-v2.sh` (local multi-process 3-node & 5-node clusters, `/readyz` checks, `/metrics` scraping, restart recovery).
   - **3-node Docker Compose + Prometheus/Grafana (`deploy/compose/docker-compose.3node.yml`):** Tested on one laptop (`scripts/chaos-docker.sh`): 4 container kills and 1 network disconnect over 40 s, `100/100` keys correct, `0` errors in `25,159` operations ([docker-chaos.txt](./docs/verification/docker-chaos.txt)); leader failed over from `n1` (term 1) to `n3` (term 2) ([docker-chaos-leader.txt](./docs/verification/docker-chaos-leader.txt)); all 3 Prometheus targets `up` and Grafana dashboard live.

     ![Grafana dashboard for the 3-node Docker Compose cluster during chaos](./docs/images/grafana-dashboard.png)

   - **Helm chart on Kubernetes (`deploy/helm/raftkv`):** `helm lint` and `helm template` passed; tested on a local `kind` cluster with TLS and auth disabled (`--set tls.enabled=false --set tls.insecureDev=true --set auth.enabled=false`), 3/3 StatefulSet pods ready, and `hello` = `world` preserved right after force-deleting leader pod `raftkv-1` (term 1 -> term 2, new leader `raftkv-0`) and after recovery to 3/3 ready ([helm-kind.txt](./docs/verification/helm-kind.txt)).
2. **Statically Validated:**
   - 18 YAML manifests (`deploy/compose/*.yml`, `deploy/k8s/*.yaml`, `deploy/prometheus/*.yml`, `deploy/grafana/provisioning/**/*.yml`, `deploy/helm/raftkv/Chart.yaml`, `values.yaml`) parsed via PyYAML `safe_load_all`.
   - `deploy/grafana/dashboard.json` (11 panels) parsed as valid JSON; `deploy/k8s/configmap.yaml` keys verified against `internal/config/config.go` struct tags.
3. **Not Yet Tested Live:**
   - The 5-node Docker Compose stack (`deploy/compose/docker-compose.5node.yml`), the raw `deploy/k8s/` manifests (`kubectl apply -k deploy/k8s`), and TLS/auth enabled on Kubernetes remain untested live.
   - Multi-arch GHCR publishing is automated via [.github/workflows/release-docker.yml](./.github/workflows/release-docker.yml) on release tags (`v*`) or explicit `workflow_dispatch`. Run locally on a Docker/Kubernetes host via:

```bash
# Docker Compose (local multi-container stack + Prometheus :9090 + Grafana :3000)
docker compose -f deploy/compose/docker-compose.3node.yml up --build -d

# Kubernetes (populate mTLS & RBAC secrets from deploy/k8s/secret-example.yaml first)
kubectl apply -k deploy/k8s

# Helm
helm upgrade --install raftkv deploy/helm/raftkv -n raftkv --create-namespace
```

---

## Benchmarks & Profiling

All benchmarks ran on **one machine** (Windows 11 + WSL2 Ubuntu `6.6.87.2-microsoft-standard-WSL2`, Intel Core i7-1165G7 @ 2.80 GHz, 8 GB RAM, 477 GB NVMe SSD, Go `1.27.5`) over localhost `127.0.0.1` loopback TCP with `--fsync=always` on real `ext4` storage (`/var/tmp` mounted on `/dev/sdd`). Raw files live in [docs/benchmark-results/](./docs/benchmark-results/), with historical matrices and caveats in [docs/BENCHMARKS.md](./docs/BENCHMARKS.md). Treat these numbers as relative single-host comparisons rather than multi-AZ production guarantees.

### 3-Node MemoryEngine vs. LSMEngine (12 Clients, `fsync=always`, `/var/tmp` `ext4`, 3-Run Median)

| Workload | Memory Median (ops/s) | Memory p50 / p99 (ms) | LSM Median (ops/s) | LSM p50 / p99 (ms) |
|---|---:|---:|---:|---:|
| Random Write | 505.0 | 24.08 / 37.76 | 138.3 | 81.28 / 127.87 |
| Sequential Write | 518.1 | 22.78 / 34.69 | 142.0 | 77.50 / 171.52 |
| Random Read (`ReadIndex`) | 6,740.3 | 1.63 / 4.52 | 4,814.7 | 2.31 / 5.89 |
| Sequential Read (`ReadIndex`) | 6,914.3 | 1.64 / 3.94 | 5,314.3 | 2.11 / 5.65 |
| Mixed 50/50 | 511.5 | 22.43 / 51.45 | 299.2 | 39.74 / 76.09 |
| Range Scan (`limit=50`) | 5,697.0 | 1.89 / 6.15 | 2,261.6 | 4.67 / 14.56 |
| Prefix Scan (`limit=50`) | 5,241.9 | 2.05 / 5.84 | 2,327.2 | 4.70 / 12.52 |
| Atomic 3-Key Txn | 490.0 | 24.18 / 40.61 | 159.0 | 75.07 / 94.27 |

- **Compaction Under Load (`64 KiB` memtable, trigger=2, 5 s):** `155.2 ops/s`, `0` errors, `11` L0->L1 compactions (`io_write_kb = 46,004 KiB`), keeping LSM disk footprint at `278,873 B`.
- **Snapshot Capture & Cold Recovery:** `568.4 ns/op` (`224 B/op`) for lock-free `CaptureImmutableSnapshot` vs `2,900,121 ns/op` (`1,272,332 B/op`) synchronous encoding (`BenchmarkCaptureImmutableVsFullEncode`); cold 3-node recovery to `/readyz` measured `689 ms` (`memory`) / `826 ms` (`lsm`).
- **Reproduce locally on real disk:** `OUT_WORKLOADS=docs/benchmark-results/workloads.txt OUT_OPS=docs/benchmark-results/compaction_snap_recovery.txt bash scripts/bench-v2.sh`

---

## Testing Strategy & Release Verification

- **All 19 Go packages with tests pass under `-race` and `goleak.VerifyTestMain`**, alongside `make lint` (`gofumpt`, `golangci-lint`, `go vet`), `make build`, `govulncheck ./...` (`No vulnerabilities found`), and `make demo`.
- **Stress & Fault Injection:** `internal/raft` `-race -count=20` and `test/integration` `-race -count=3` passed; `test/linearizability` passed 20-run `-long-chaos` (21,600 single-key ops across `SIGKILL`, partitions, and snapshots) plus extended multi-key `Scan`/conditional `Txn`/delay/partition checks.
- **Native Fuzzing:** 9 fuzz targets across WAL records, snapshot headers, staging metadata, SSTable blocks, sparse indexes, Bloom filters, manifests, commands, and scan tokens.

---

## Troubleshooting

1. **Slow disk `fsync` or flaky tight timeouts on Windows WSL2 `/mnt/d`:** Windows drvfs/9p (`fsync` on `/mnt/*`) is much slower than native WSL2 Linux ext4. Put `--data-dir` on `/tmp` or `/var/tmp` inside WSL2 when running local clusters or benchmarks.
2. **Client receives `FAILED_PRECONDITION` / cannot follow redirect in Docker Compose:** Set `--client-peers` to client-reachable `host:port` mappings (e.g. `n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003`). `pkg/client` also falls back to configured seed addresses if a hinted hostname is unresolvable.
3. **Permission denied on `/var/lib/raftkv/data` after upgrading an older Docker volume:** Earlier images lacked `/var/lib/raftkv/data` owned by `65532:65532` (`nonroot`). Reset old named volumes cleanly with `docker compose -f deploy/compose/docker-compose.3node.yml down -v`.
4. **TLS handshake failure when running locally without certs:** TLS 1.3 mTLS is enabled by default. Pass `--insecure-dev` on both `raftkv-server` and `raftkv` for unencrypted local development, or generate local CA/node/client certs with `scripts/gen-certs.sh`.
5. **Startup validation error on election timeout:** `internal/config` enforces `election_timeout_min >= 5 * heartbeat_interval` and `election_timeout_max >= election_timeout_min`.
6. **Adding a new node (`n4`) fails to join:** Start `n4` with an empty `--data-dir` and **`--bootstrap=false`** (never `--bootstrap` when joining an existing cluster), then run `raftkv add-node n4 <raft_addr> --learner` followed by promotion.

---

## Known Limitations & Future Work

- **Known limitations:** Single Raft group (no horizontal range sharding / Multi-Raft); no leader leases or follower reads (`ReadIndex` always checks quorum); bounded single-entry `Txn` limits (`64` conditions, `64` ops); same-machine WSL2 benchmark environment; 3-node Docker Compose chaos and the Helm chart (tested on a local `kind` cluster with TLS and auth disabled) were verified on one host, while the 5-node Compose stack, raw `deploy/k8s/` manifests, and TLS/auth on Kubernetes remain untested live.
- **Future work:** Multi-Raft sharding + 2PC across shards, clock-bounded leader leases, follower reads, and vectorized SSTable block caching.

---

## Documentation Index

- [docs/ENGINEERING_CASE_STUDIES.md](./docs/ENGINEERING_CASE_STUDIES.md) — Deep dives into real hardening bugs, root causes, and regression tests
- [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md) — Component architecture, write path, `ReadIndex` read path, and crash-recovery flow
- [docs/BENCHMARKS.md](./docs/BENCHMARKS.md) — Charts, full workload matrices, profiling optimization, and raw telemetry caveats
- [docs/POSTMORTEMS.md](./docs/POSTMORTEMS.md) — Robustness incident postmortems (large batches, slow snapshots, event-loop blocking)
- [docs/STORAGE_ENGINE.md](./docs/STORAGE_ENGINE.md) · [docs/WAL_FORMAT.md](./docs/WAL_FORMAT.md) · [docs/TRANSACTIONS.md](./docs/TRANSACTIONS.md) · [docs/SNAPSHOT_TRANSFER.md](./docs/SNAPSHOT_TRANSFER.md)
- [docs/SECURITY.md](./docs/SECURITY.md) · [docs/OPERATIONS.md](./docs/OPERATIONS.md) · [docs/DESIGN_DECISIONS.md](./docs/DESIGN_DECISIONS.md)
- [docs/DEMO_GUIDE.md](./docs/DEMO_GUIDE.md) · [docs/RELEASE_NOTES_v2.0.0.md](./docs/RELEASE_NOTES_v2.0.0.md) · [CHANGELOG.md](./CHANGELOG.md)

## References

1. Diego Ongaro & John Ousterhout, *"In Search of an Understandable Consensus Algorithm (Extended Version)"*, USENIX ATC 2014.
2. Diego Ongaro, *"Consensus: Bridging Theory and Practice"*, PhD Dissertation, Stanford University, 2014.
3. Anish Athalye, *"Porcupine: A Fast Linearizability Checker in Go"*, 2017.
