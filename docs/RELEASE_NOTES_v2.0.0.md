# RaftKV v2.0.0 Release Notes (Draft)

> **Status:** Draft prepared from `feat/raftkv-production-hardening` for user review prior to tagging `v2.0.0` or publishing container images.

**Release Title:** `RaftKV v2.0.0 — Pluggable LSM Storage, Atomic Multi-Key Transactions & Hardened Raft Consensus`

---

## Feature Summary

- **From-Scratch Raft Consensus Engine (`internal/raft`):** Single-goroutine event loop implementing Extended Raft Figure 2 elections and log replication, PreVote (§9.6), CheckQuorum (§4.2.3), Figure 8 election `NoOp` commit barrier, fast log backtracking, byte/count-bounded replication batches (`max_append_bytes = 1 MiB`), bounded keepalive heartbeats during large transfers, `ReadIndex` linearizable reads (§6.4), `TimeoutNow` graceful leadership transfer (§3.10), and learner-to-voter single-server membership changes (§4.1).
- **Dual Storage Backends (`internal/storage`, `internal/wal`, `internal/snapshot`):**
  - Custom segmented CRC32C consensus WAL (`always` / `batch` sync policies, torn-tail recovery truncation vs mid-log corruption refusal).
  - Pluggable `storage.Engine` supporting `MemoryEngine` (`O(1)` lock-free copy-on-write B-tree snapshots) and disk-backed `LSMEngine` (skiplist Memtable, dedicated storage WAL, 4 KiB CRC-block SSTables, sparse index, Bloom filters, atomic `MANIFEST`, refcounted L0->L1 compaction).
  - Background `SaveSnapshot` execution offloaded from the Raft loop plus `StagingStore` resumable chunked `InstallSnapshot` transfers.
- **KV, Scan & Transaction APIs (`internal/kv`, `internal/server`, `pkg/client`, `cmd/raftkv`):**
  - Linearizable `Put`, `Get`, `Delete`, `CompareAndSwap` with `(client_id, seq)` idempotent deduplication and `LeaderHint` redirects.
  - Paginated `[start, end)` `Scan` and `ScanPrefix` with CRC32C cursor tokens and optional snapshot sessions.
  - Single-entry atomic multi-key `Txn` (`IfExists` / `IfValue` preconditions + multi-key mutations).
- **Security & Observability (`internal/security`, `internal/metrics`, `deploy/`):**
  - Enforced TLS 1.3 mTLS (`CertReloader` hot reload + expiry monitoring), YAML RBAC bearer tokens (`TokenStore`), constant-time comparisons, per-client rate limits, concurrency caps, and redacted audit logs.
  - Per-node Prometheus collectors (`/metrics`), Grafana dashboard, alert rules, Kubernetes manifests (`deploy/k8s/`), Helm chart (`deploy/helm/raftkv/`, chart `2.0.0` / `appVersion: "2.0.0"`), and multi-arch Dockerfile (`ghcr.io/roohi147/raftkv:2.0.0`).

---

## Verification Results

All checks below ran on the release branch (`feat/raftkv-production-hardening`) on WSL2 Ubuntu (`go1.27.5`, `linux/amd64`):

- **Lint & Static Analysis:** `make lint` (`gofumpt -l .`, `golangci-lint run ./...`, `go vet ./...`) — **PASS (0 issues)**
- **Builds:** `make build` (`amd64`) & `GOOS=linux GOARCH=arm64 go build ./cmd/...` — **PASS**
- **Dependency Vulnerabilities:** `govulncheck ./...` (after upgrading `golang.org/x/net` to `v0.64.0`) — **PASS (`No vulnerabilities found.`)**
- **Race-Enabled Tests:** `go test -race -count=1 ./...` — **PASS across all 18 packages with tests** (`goleak` clean)
- **Linearizability & Chaos:** Multi-process `SIGKILL`, TCP partition & forwarding delay proxy, snapshots, and Porcupine single-key (20-run `-long-chaos`, `21,600` ops) + multi-key (`Put`/`Delete`/`Scan`/`ScanPrefix`/conditional `Txn`) checks — **PASS**
- **End-to-End Failover Demos:** `make demo` (`scripts/demo.sh`) & `demos/leader-failure/run-all.sh` — **PASS**

---

## Known Limitations & Deployment Status

- **Single Consensus Group:** RaftKV runs a single Raft group (no Multi-Raft sharding or cross-shard 2PC); no leader leases or follower reads (`ReadIndex` verifies quorum).
- **Single-Host Benchmark Caveat:** Real-disk benchmark telemetry in [docs/BENCHMARKS.md](./BENCHMARKS.md) and [docs/benchmark-results/](./benchmark-results/) ran on `/var/tmp` (`ext4` on `/dev/sdd`) over `127.0.0.1` loopback TCP under WSL2 Ubuntu and must not be extrapolated into multi-AZ production guarantees.
- **Orchestrator Verification Status:** YAML/JSON manifests (`deploy/compose/`, `deploy/k8s/`, `deploy/prometheus/`, `deploy/grafana/`) and config tags were validated offline, whereas live Docker container smoke tests (`docker`), `helm lint` / `helm template`, and live Kubernetes StatefulSet scheduling (`kubectl`) were **not executed** on the build host because those daemon/CLI tools were unavailable.

---

## Container Image & Helm Installation

**Docker Image Reference:** `ghcr.io/roohi147/raftkv:2.0.0` (built from [deploy/docker/Dockerfile](../deploy/docker/Dockerfile) via [.github/workflows/release-docker.yml](../.github/workflows/release-docker.yml))

```bash
# Install or upgrade on Kubernetes via Helm (populate TLS/auth secrets first; see docs/OPERATIONS.md)
helm upgrade --install raftkv deploy/helm/raftkv \
  --namespace raftkv \
  --create-namespace \
  --set image.repository=ghcr.io/roohi147/raftkv \
  --set image.tag=2.0.0
```

## Documentation

- [README](../README.md) · [Portfolio Overview](./PORTFOLIO_OVERVIEW.md) · [Architecture](./ARCHITECTURE.md)
- [Engineering Case Studies](./ENGINEERING_CASE_STUDIES.md) · [Benchmarks](./BENCHMARKS.md) · [Operations](./OPERATIONS.md)
- [Security](./SECURITY.md) · [Storage Engine](./STORAGE_ENGINE.md) · [Transactions](./TRANSACTIONS.md) · [Demo Guide](./DEMO_GUIDE.md)
