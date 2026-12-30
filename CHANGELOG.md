# Changelog

All notable changes to RaftKV will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Phase 0: Repository skeleton, MIT license, `.gitignore`, `PROMPT.md`, `PROGRESS.md`, `Makefile`, `.golangci.yml`, `.github/workflows/ci.yml`, and initial `docs/ARCHITECTURE.md` with Mermaid diagrams.
- Phase 1: Segmented CRC32C WAL with torn-tail truncation, mid-log corruption refusal, `SyncAlways`/`SyncBatch` (2 ms deferred-fsync window), and `FuzzDecodeRecord` (`internal/wal`, `docs/WAL_FORMAT.md`); atomic snapshot store with fallback recovery and `FuzzDecodeHeader` (`internal/snapshot`); deterministic KV state machine with `(client_id, seq)` dedup and leader-timestamp session expiry (`internal/kv`).
- Phase 2: Protobuf schemas (`raft.proto`, `kv.proto`, `admin.proto`) and `buf` codegen (`gen/raftkv/v1`); protobuf `kv.Command` encoding; hierarchical configuration (`internal/config`); real & deterministic fake clocks (`internal/clock`); `Transport` interface with `SimNet` fault-injecting network and `GRPCTransport` with 1 MiB streaming `InstallSnapshot` (`internal/transport`); HTTP admin server (`/healthz`, `/readyz`, `/metrics`, `/debug/pprof/`) and runnable `raftkv-server` binary.
- Phase 3: Single-goroutine Raft consensus event loop (`internal/raft`), randomized election timers, `RequestVote` with §5.4.1 log up-to-date check, `PreVote` (§9.6), leader heartbeats, `CheckQuorum` step-down, and `HardState` persistence via `Storage`/`WALStorage`, verified with `-count=50`.
- Phase 4: Log replication (`Propose`, election no-op entry, full Figure 2 `AppendEntries` consistency checks, fast backtracking via `ConflictTerm`/`ConflictIndex`, `MaxAppendEntries` batching, `MaxInflightAppends` pipelining, §5.4.2 / Figure 8 commit advancement, and ordered `applyLoop` -> `ApplyCh`), verified with `-count=50`.
- Phase 5: Raft WAL/snapshot recovery integration, local log compaction with WAL segment deletion (`Node.Snapshot` + `Storage.CompactWAL`), chunked `InstallSnapshot` replication (§7 / Fig. 13 over `SimNet` and 1 MiB gRPC streaming), per-node non-zero entropy fix for `Seed == 0`, verified with `-race -count=50` (`85.3%` coverage).
- Phase 6: Linearizable `ReadIndex` (§6.4) in `internal/raft` (`86.3%` cov), full `NodeRuntime` / `KVService` / `AdminService.Status` / interceptors in `internal/server`, fault-tolerant `pkg/client` with `LeaderHint` follow + full-jitter backoff + `(client_id, seq)` idempotency, Cobra CLI `cmd/raftkv`, live `cmd/raftkv-server` wiring, and 3-node localhost gRPC integration & duplicate-retry tests.
- Phase 7: Chaos & linearizability hardening — 5-node crash/restart/partition churn (`internal/raft` `-count=50`), 30s continuous SimNet+WAL+Snapshot churn and real gRPC crash/compaction chaos (`test/chaos`), and key-partitioned Porcupine linearizability checker verified across 20 chaos runs (`test/linearizability`).
- Phase 8: Dynamic single-server membership changes (§4.1: non-voting learners, automatic catch-up & promotion, safe self/peer removal, current-term commit barrier, truncation rollback), `TimeoutNow` leadership transfer (§3.10), `AdminService` (`AddNode`, `RemoveNode`, `TransferLeadership`, `TriggerSnapshot`), and client/CLI admin commands (`add-node`, `remove-node`, `transfer-leader`).
- Phase 9: Mutual TLS 1.3 transport security (`internal/security`), `scripts/gen-certs.sh` local CA/node/client cert generator, constant-time bearer-token authentication for KV/Admin gRPC APIs, strict `--insecure-dev` gating, and integration/security tests verifying no secret leakage in logs.
- Phase 10: Isolated Prometheus metrics registry (`internal/metrics`, all `raftkv_*` collectors wired to `/metrics`), WAL/Raft timing hooks, `role` fields across Raft logs, graceful `<10s` shutdown with automatic leadership transfer + WAL flush, streaming `Backup` RPC + `raftkv backup -o`, and `raftkv-server --restore` single-node cluster recovery.
- Phase 11: HdrHistogram benchmark tool (`cmd/raftkv-bench` & `scripts/bench.sh`), `pprof` profiling + Raft event-loop batching optimization (+294.8% write throughput vs. earlier unbatched version, 4.01x lower p50 latency), and 24-scenario benchmark matrix in `docs/BENCHMARKS.md`.
- Phase 12: Multi-stage distroless `Dockerfile` (`CGO_ENABLED=0`, `nonroot`), 3-node and 5-node Docker Compose topologies with Prometheus & Grafana dashboarding, `scripts/chaos-docker.sh`, narrated `scripts/demo.sh` (`make demo`), and GitHub Actions CI pipeline.
- Phase 13: Complete repository documentation (`README.md` with Mermaid architecture/sequence diagrams and limitations), 9 ADRs (`docs/DESIGN_DECISIONS.md`), 45 technical interview Q&As (`docs/INTERVIEW_PREP.md`), and benchmark-verified `RESUME_BULLETS.md`.
- Phase 14: Review fixes — anchored `.gitignore` binaries to `/`; stale `InstallSnapshot` & `applyWorker` snapshot guards; fail-stop Raft on storage failures (`ErrStorageFailure`); thread-safe concurrent client write serialization (`pkg/client`); `--client-peers` for populated `LeaderHint.LeaderClientAddr`; separate `raft_rpc_timeout` (120 ms); passive learner boot when `--bootstrap=false`; min-heap O(log C) KV dedup expiration; honest `fsync=batch` documentation; `go mod tidy` & stale `doc.go` cleanup.
- Robustness Fixes (`fix/robustness`, Phases 0–7):
  - Byte-bounded `AppendEntries` batches (`max_append_bytes = 1 MiB`), derived client/peer gRPC message limits, `raft_append_timeout` (`2 s`), and rate-limited peer append failure warnings.
  - Chunk-progress `InstallSnapshot` streaming (`snapshot_progress_timeout = 10 s`, `snapshot_install_timeout = 60 s`), concurrent transfer heartbeats, lifecycle cancellation, bounded compaction deferral, and exact-size snapshot stream assembly in `GRPCTransport`.
  - Offloaded `SaveSnapshot` off the Raft event loop (local & received snapshots), serialized `snapshot.Store.Save`, eliminated redundant full-snapshot buffer copies, and enforced atomic `(appliedIdx, appliedTerm, state)` capture (`captureStoreSnapshot` + `applyExecMu -> mu`).
  - Nonroot `/var/lib/raftkv/data` ownership in Dockerfile, host-reachable `--client-peers` + `pkg/client` unresolvable-hint fallback, topology-specific Prometheus configs, Grafana datasource/dashboard auto-provisioning, and `--fsync=always` across Compose & `demo.sh`.
  - Real-process `SIGKILL` + TCP proxy partition linearizability chaos suite (`1,080` ops/run, 3-run CI & 20-run `-long-chaos`) with Porcupine uncertain-operation support.
  - 3-run benchmark matrix medians/ranges, 64 MiB large-state before/after benchmarks, `65 MiB` catch-up / `200 MiB` save / `250 MiB` install scale verification (`docs/bench/`), `docs/POSTMORTEMS.md`, and documentation accuracy fixes.
- RaftKV 2.0 Audit & Phase 1 (`feat/raftkv-2.0`):
  - Repository audit & roadmap (`docs/ROADMAP_2.0.md`) and storage architecture specification (`docs/STORAGE_ENGINE.md`).
  - Pluggable `storage.Engine` interface (`internal/storage`) with copy-on-write B-tree `MemoryEngine` (`O(1)` snapshots, ordered forward/reverse scans) and disk-backed `LSMEngine` (Memtable skiplist + rotation, CRC32C storage WAL with torn-tail recovery, immutable SSTables with CRC data blocks, sparse index & Bloom filter, atomic `MANIFEST`, L0->L1 compaction with refcounted `StorageSnapshot` pinning, crash recovery, and fuzzers).
  - Integrated `storage.Engine` into `kv.Store` (`ApplyAt`, atomic `(KV + dedup + membership + __raft/applied)` batching), `NodeRuntime` (idempotent startup replay skip for entries `<= PersistedApplied`), and `internal/config` (`--storage-engine=memory|lsm`, `--lsm-memtable-bytes`, `--lsm-compaction-trigger`, `--lsm-bloom-fp-rate`, `--lsm-sync-wal`).
- RaftKV 2.0 Phase 2 (`feat/raftkv-2.0`):
  - Extended `kv.proto` + `buf` codegen with `Scan` and `ScanPrefix` RPCs supporting inclusive/exclusive `[start_key, end_key)` bounds, reverse order, bounded `limit` / `max_bytes` streaming, linearizable `ReadIndex`, CRC32C-authenticated cursor tokens (`internal/server/scan_token.go`), and optional pinned point-in-time `consistent_snapshot` sessions (`NodeRuntime`).
  - Added `Scan`, `ScanPrefix`, and `ScanAll` in `pkg/client` and `raftkv scan` / `raftkv scan-prefix` CLI commands.
- RaftKV 2.0 Phase 3 (`feat/raftkv-2.0`):
  - Added single-entry replicated atomic multi-key transactions (`COMMAND_TYPE_TXN`, `KVService.Txn`) with `EXISTS` / `VALUE` preconditions, atomic multi-key `Put`/`Delete` execution via `storage.Engine.ApplyBatch`, `KVSM` v2 snapshot dedup continuity, `client.BeginTxn()`/`CommitTxn`/`Abort`, `raftkv txn` CLI, and `docs/TRANSACTIONS.md`.
- RaftKV 2.0 Phase 4 (`feat/raftkv-2.0`):
  - Added `kv.Store.CaptureImmutableSnapshot()` (`O(1)` lock-free `StorageSnapshot` + metadata capture, `205.5 ns/op` vs `3.69 ms/op` full encode at 5,000 keys) and offloaded periodic snapshot encoding & `raftNode.Snapshot` calls from `applyWorker` onto a bounded background goroutine (`periodicSnapRunning`) with clean `Stop()` cancellation and idempotency.
- RaftKV 2.0 Phase 5 (`feat/raftkv-2.0`):
  - Added resumable chunked `InstallSnapshot` protocol (`GetSnapshotTransferStatus` handshake, `transfer_id`, `chunk_seq`, `chunk_crc32c`, `total_bytes`, `total_crc32c`) and persistent `snapshot.StagingStore` with crash recovery, duplicate/out-of-order/checksum guards, bounded staging quota cleanup, and `docs/SNAPSHOT_TRANSFER.md`.
- RaftKV 2.0 Phase 6 (`feat/raftkv-2.0`):
  - Added dynamic RBAC `TokenStore` (`read`, `write`, `admin`, RFC3339 expiry, immediate `Revoke()`, live file polling & `POST /admin/reload`), hot-reloading `CertReloader` with near-expiry warnings (`GET /admin/certs`), per-client token-bucket rate limiter & max-concurrency limiter, redacted security audit logs, HTTP admin bearer enforcement, and `docs/SECURITY.md`.
- RaftKV 2.0 Phase 7 (`feat/raftkv-2.0`):
  - Expanded Prometheus `Registry` (`raft_election_duration_seconds`, commit/applied lags, `raft_append_entries_failures_total`, snapshot transfer progress/resumes/failures, LSM Memtable/SSTable/disk/WAL/compaction/Bloom counters, security failure counters), `pkg/client.Stats()`, Prometheus `alerts.yml`, and updated `deploy/grafana/dashboard.json`.
- RaftKV 2.0 Phase 8 (`feat/raftkv-2.0`):
  - Added multi-key `MultiKeyModel` (`ScanPrefix` + `Txn`) Porcupine chaos test (`test/linearizability`), minority-partition / simultaneous-restart / duplicate-RPC tests (`internal/raft`), orphan SSTable & write-error tests (`internal/storage`), shutdown-under-load test (`internal/server`), and `FuzzDecodeCommand` + `FuzzDecodeScanToken` fuzz targets.
- RaftKV 2.0 Phase 9 (`feat/raftkv-2.0`):
  - Extended `cmd/raftkv-bench` with `--workload`, `--pattern`, `--scan-limit`, `--txn-keys`, and collected repeatable 3-run Memory vs LSM, 3-node vs 5-node, compaction-under-load, snapshot-under-load, and recovery benchmarks via `scripts/bench-v2.sh` (`docs/bench/`, `docs/BENCHMARKS.md`).
- RaftKV 2.0 Phase 10 (`feat/raftkv-2.0`):
  - Added Kubernetes StatefulSet, headless/client Services, PodDisruptionBudget, ConfigMap, Secrets template, and Kustomization (`deploy/k8s/`), Helm chart (`deploy/helm/raftkv/`), and `docs/OPERATIONS.md`.
- RaftKV 2.0 Phase 11 (`feat/raftkv-2.0`):
  - Added CLI subcommands (`verify-backup`, `storage-stats`, `snapshot-status`, `health`, `replication-status`, `diagnostics`), Go SDK examples (`pkg/client/example_test.go`), ADRs 10–15 (`docs/DESIGN_DECISIONS.md`), and updated `README.md`, `ARCHITECTURE.md`, `ROADMAP_2.0.md`, `RESUME_BULLETS.md`, `PROGRESS.md`, and `CHANGELOG.md`.
- Hardening Audit (`feat/raftkv-production-hardening`):
  - Fixed `CheckQuorum` false step-downs via non-blocking `rpcRespCh` drain before quorum check and bounded one-in-flight keepalive heartbeats during large `AppendEntries` RPCs; added `InstallSnapshot` fallback when unconfirmed `AppendEntries` probes time out repeatedly (`TestUnconfirmedAppendTimeoutFallsBackToInstallSnapshot`).
  - Eliminated multi-MB replication stalls via single-allocation `wal.EncodeEntryRecord` CRC computation and `4 MiB`/`8 MiB` HTTP/2 flow-control windows; exposed `NodeRuntime.AppliedIndex()` and fixed port reservation/state-machine wait races across `test/integration`.
  - Fixed `LSMEngine` error paths so created SSTable readers/files are closed & removed on `MANIFEST` failure and `nextWALNum` rolls back cleanly on failed WAL rotation; added manifest-failure FD/tombstone safety test.
  - Extended `test/linearizability` multi-key Porcupine suite to cover `Scan` (`[start, end)`), conditional `Txn`, TCP proxy forwarding delays, snapshot creation, and minority partitions alongside 20-run `-long-chaos` (21,600 ops, 0 violations).
  - Upgraded `golang.org/x/net` to `v0.64.0` resolving `GO-2026-7051` (`govulncheck ./...` zero findings), validated deploy YAML/JSON manifests, and saved fresh benchmark telemetry in `docs/benchmark-results/`.
- Portfolio Preparation & Release Engineering (`feat/raftkv-production-hardening`):
  - Added `docs/PORTFOLIO_OVERVIEW.md` and `docs/ENGINEERING_CASE_STUDIES.md` (snapshot fallback pinning, `CheckQuorum` & large-request stalls, `LSMEngine` manifest-failure FD/file cleanup).
  - Updated `README.md`, `docs/ARCHITECTURE.md` (9-subsystem component diagram + Node Recovery path), `docs/BENCHMARKS.md` (Mermaid `xychart-beta` charts), and `scripts/demo.sh` (strict `[PASS]`/`[FAIL]` readiness & catch-up gates).
- Final Release Engineering (`feat/raftkv-production-hardening`):
  - Added tag/manual-gated multi-arch GHCR container workflow `.github/workflows/release-docker.yml` (`ghcr.io/roohi147/raftkv:2.0.0`) and multi-platform `BUILDPLATFORM` support in `deploy/docker/Dockerfile`.
  - Replaced silent optional benchmark suppression in `scripts/demo.sh` with explicit `[ OK ]`/`[WARN]` preload reporting.
  - Added modular failure-and-recovery demonstration scripts under `demos/leader-failure/`, `docs/DEMO_GUIDE.md`, and `docs/DEMO_RECORDING_SCRIPT.md`.
  - Added `docs/INTERVIEW_PREPARATION.md` (Raft, WAL, LSM, Snapshot internals, 4 codebase case studies, 75 Q&As), `docs/RELEASE_NOTES_v2.0.0.md`, and `docs/FINAL_RELEASE_CHECKLIST.md`.
  - Removed internal prompt/resume files (`PROMPT.md`, `RESUME_BULLETS.md`) and stale references prior to public GitHub publication.
