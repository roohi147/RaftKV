# RaftKV 2.0 Repository Audit & Architectural Roadmap

**Baseline:** branched from `fix/robustness` (`f34521e`) -> implemented on `feat/raftkv-2.0`, Go `1.27.5` (`linux/amd64`).
**Status:** All Phases 1–11 implemented and verified cleanly on `feat/raftkv-2.0`.

---

## 1. Repository Audit

### 1.1 Existing Architecture & Verified Data Flows

RaftKV currently comprises four cohesive layers:

1. **Client & CLI (`pkg/client`, `cmd/raftkv`, `cmd/raftkv-bench`):**
   - `pkg/client.Client` discovers cluster leadership from seed addresses, follows `LeaderHint{leader_id, leader_client_addr}` (falling back cleanly to reachable seeds when internal DNS names are unreachable from the host), serializes mutations per client via `writeSem` so `(client_id, seq)` stays ordered, and retries transient failures with full-jitter exponential backoff.
   - `cmd/raftkv` provides Cobra CLI commands (`put`, `get`, `delete`, `cas`, `status`, `members`, `add-node`, `remove-node`, `transfer-leader`, `backup`).
   - `cmd/raftkv-bench` drives concurrent `Put`/`Get` load and emits `HdrHistogram` percentile tables.

2. **Server & Security Layer (`internal/server`, `internal/security`, `internal/metrics`):**
   - `NodeRuntime` wires gRPC `KVService` + `AdminService` + `RaftService`, HTTP `AdminServer` (`/healthz`, `/readyz`, `/metrics`, `/debug/pprof/`), `wal.WAL`, `snapshot.Store`, `kv.Store`, and `raft.Node`.
   - `interceptors.go` enforces panic recovery, per-RPC `request_id` logging, Prometheus request recording (`internal/metrics`), and `AuthFn` (`security.TokenAuthFunc` constant-time bearer comparison). `internal/security` enforces TLS 1.3 mTLS (`RequireAndVerifyClientCert`).

3. **Consensus Layer (`internal/raft`, `internal/transport`, `internal/clock`):**
   - `Node.run` owns all Raft consensus state (`currentTerm`, `votedFor`, `log`, `commitIndex`, `lastApplied`, `nextIndex`, `matchIndex`, `members`) inside a single goroutine event loop. Outbound RPCs and disk `SaveSnapshot` execute on background workers reporting via `rpcRespCh`.
   - **Write path:** `KVService` validates key/value sizes -> `NodeRuntime.proposeAndApply` stamps `clk.Now().UnixNano()`, protobuf-encodes `kv.Command`, and calls `raftNode.Propose` -> `dispatchInbound`/`handleProposeBatch` coalesces concurrent proposals, writes & fsyncs `wal.WAL` (`WALStorage.AppendEntries`), and replicates via `GRPCTransport` (`max_append_entries=512`, `max_append_bytes=1 MiB`) -> majority `matchIndex` in current term advances `commitIndex` -> `applyLoop` pushes `ApplyMsg` to `NodeRuntime.applyWorker` -> `kv.Store.Apply` updates state and dedup table -> waiter unblocks.
   - **Read path:** `KVService.Get` calls `raftNode.ReadIndex` (requires a current-term commit, broadcasts heartbeat round to confirm majority leadership, captures `readIndex = commitIndex`) -> `NodeRuntime.waitApplied(readIdx)` waits for `appliedIdx >= readIdx` -> `kv.Store.Get`.
   - **Snapshot & Compaction:** `snapshot.Store` writes `snap-<term>-<index>.snap` atomically (`*.tmp -> fsync -> rename -> fsync(dir)`). `GRPCTransport.SendInstallSnapshot` streams 1 MiB chunks with `snapshot_progress_timeout` (10 s) and `snapshot_install_timeout` (60 s), while `raft.Node` keeps heartbeats alive and bounds compaction deferral.

4. **Storage & State Machine (`internal/wal`, `internal/snapshot`, `internal/kv`):**
   - `internal/wal`: Segmented CRC32C WAL (`wal-<16d>.log`) storing `Entry`, `HardState`, and `SnapshotMarker`. Truncates torn tail records on recovery; refuses mid-log corruption; preserves `HardState` across `TruncateAfter`.
   - `internal/kv.Store`: In-memory `map[string][]byte` + `dedup` map with deterministic min-heap TTL eviction (`SessionTTL = 1h` using replicated timestamps) + `membership []snapshot.Member`. Encodes/restores `KVSM` v1 binary snapshot bodies.

### 1.2 Features Already Implemented (No Duplication Needed)

The following capabilities already exist and satisfy baseline requirements:
- Complete Raft consensus (Figure 2, PreVote §9.6, CheckQuorum, ReadIndex §6.4, TimeoutNow §3.10, learner-to-voter single-server membership §4.1, byte+count batching, pipelining, fast backtracking).
- Segmented CRC32C Raft WAL (`SyncAlways` + 2 ms `SyncBatch`), atomic snapshot persistence (`Store.Save`), backup download & `--restore` boot.
- Offloaded `SaveSnapshot` disk writes from Raft's event loop (`localSnapSaveDoneMsg` / `recvSnapSaveDoneMsg`) and `applyExecMu -> mu` atomic snapshot index capture.
- TLS 1.3 mTLS, constant-time bearer auth, isolated per-node Prometheus registry (`13` metrics), Grafana provisioning, 3/5-node Docker Compose, CI pipeline, `SimNet` + `FakeClock` stress tests (`-count=50`), native fuzzers (`FuzzDecodeRecord`, `FuzzDecodeHeader`), and Porcupine linearizability tests (including separate-process `SIGKILL` & TCP partition proxy).

### 1.3 Confirmed Limitations & Gaps

1. **In-memory-only KV state machine:** `kv.Store` holds all active keys and dedup entries in a Go `map[string][]byte`, bounding dataset size to RAM and requiring full key sorting (`sort.Strings`) on every snapshot.
2. **Point operations only:** `kv.proto` exposes only `Put`, `Get`, `Delete`, `CompareAndSwap`; no `Scan`, `ScanPrefix`, paginated range queries, or consistent range iterators exist.
3. **Single-key mutations only:** No multi-key atomic `CommitTxn` / read-set / condition-checked transaction command exists.
4. **Apply-worker stall during snapshot encoding:** Although disk `SaveSnapshot` is offloaded from `Node.run`, `NodeRuntime.handleApplyMsg` still calls `rt.store.Snapshot()` synchronously under `applyExecMu`, blocking subsequent committed entries from applying while the entire KV map is sorted and serialized.
5. **Non-resumable `InstallSnapshot` transfers:** Interrupted transfers discard partial progress and restart at offset 0.
6. **Static security controls:** Bearer tokens are read once at startup with no live rotation, expiry/revocation, RBAC permissions, request rate/concurrency limiting, admin HTTP hardening, audit logs, or certificate expiry monitoring.
7. **Missing Kubernetes & Helm artifacts:** `deploy/` contains Docker Compose configs, Prometheus configs, and Grafana assets, but no Kubernetes manifests or Helm chart.
8. **Baseline `-race` integration test note:** `TestMaxSizePutAndCASReplication` passes cleanly without `-race` (`1.94 s`), but can hit `DeadlineExceeded` under `-race` because replicating a ~5 MiB CAS payload under `-race` trips the test's `220 ms` `ElectionTimeoutMin` CheckQuorum window.

### 1.4 Potential Correctness Risks & Design Invariants

1. **Raft WAL vs. Storage Engine WAL Isolation & Replay Determinism (Critical):**
   - **Boundary:** `data_dir/wal` (`internal/wal`) strictly owns Raft consensus durability (`HardState`, replicated log entries, `SnapshotMarker`). `data_dir/engine` owns state-machine persistence (`LSMEngine` WAL, Memtables, SSTables, `MANIFEST`). Neither shares files or formats.
   - **Replay trap if unguarded:** Suppose `LSMEngine` crashes after persisting Raft index `105` in its own WAL while Raft's latest snapshot is at index `100`. On restart, Raft replays entries `101..105` into `applyWorker`. If `LSMEngine` already reflects index `105` (`k="v2"`), re-executing earlier `CAS` / dedup entries (`101`) against future state would diverge or corrupt the dedup table!
   - **Invariant to enforce:** `kv.Store` persists `(KV state mutations + dedup session updates + membership + __sys/applied_index + __sys/applied_term)` **atomically in one storage-engine `ApplyBatch`** (disjoint `\x00` system namespace vs `\x01` user namespace so user keys never collide). On startup replay, any `ApplyMsg` with `CommandIndex <= persistedAppliedIndex` is skipped idempotently (updating only in-memory `rt.appliedIdx`/waiters). When `Restore(snap)` runs from an `InstallSnapshot` or `--restore` with `snap.Index > appliedIndex`, the engine atomically replaces state and records `appliedIndex = snap.Index`.

2. **Compaction vs. Snapshot Isolation:** Background SSTable compaction in `LSMEngine` must never unlink an SSTable file referenced by an active `StorageSnapshot` handle. Every `StorageSnapshot` increments reference counts on its `Version` SSTables and decrements them on `Release()`.

3. **Deterministic Execution Across Nodes:** Range scans, multi-key transactions, and session TTL expirations must yield identical results on every node (same sorted key order, replicated leader timestamp `TimestampUnixNano`, bounded limits).

4. **Resumable `InstallSnapshot` Atomicity:** Partial chunks must stay isolated in temporary staging files keyed by `(transfer_id, term, index)` with per-chunk and whole-snapshot CRC32C verification, orphaned-transfer cleanup, and atomic state installation only after full verification.

### 1.5 Performance Bottlenecks

1. **`applyWorker` snapshot encoding pause:** Sorting and encoding a full in-memory map synchronously under `applyExecMu` freezes state-machine application during large snapshots. Versioned/COW/pinned `StorageSnapshot` handles let encoding run in a background goroutine while `applyWorker` immediately moves on to `index+1`.
2. **Unordered Go map snapshots & lack of range indexes:** Switching `MemoryEngine` to an ordered structure (e.g. copy-on-write B-tree or sorted snapshot) and `LSMEngine` to sorted Memtables + SSTables with sparse indexes & Bloom filters avoids O(N log N) sorting on every snapshot and supports O(log N + K) range queries.
3. **Full-transfer restart penalty on `InstallSnapshot`:** Adding resumable offsets avoids re-transmitting multi-hundred-MB prefixes on flaky links.

---

## 2. Proposed Architecture & Phase Dependencies

```mermaid
flowchart LR
    P1["Phase 1: StorageEngine + MemoryEngine + LSMEngine"] --> P2["Phase 2: Range & Prefix Scans"]
    P1 --> P3["Phase 3: Atomic Multi-Key Transactions"]
    P1 --> P4["Phase 4: Non-Blocking Snapshot Capture"]
    P4 --> P5["Phase 5: Resumable InstallSnapshot"]
    P2 --> P8["Phase 8: Extended Tests & Porcupine"]
    P3 --> P8
    P5 --> P8
    P1 --> P7["Phase 7: Advanced Observability"]
    P6["Phase 6: Security & RBAC & Rate Limits"] --> P8
    P8 --> P9["Phase 9: Benchmarks & Scale"]
    P7 --> P10["Phase 10: Kubernetes & Helm"]
    P9 --> P11["Phase 11: CLI, SDK & Final Docs"]
```

### Phase Summary

| Phase | Priority | Scope | Key Packages / Artifacts |
|---|---:|---|---|
| **1. Storage Engine Abstraction & LSM** | 1 | `storage.Engine`, `MemoryEngine`, full `LSMEngine` (Skiplist/ordered Memtable + immutable rotation, storage WAL with CRC32C + torn-tail recovery, immutable SSTables with data blocks, sparse index, Bloom filter & footer CRC, `MANIFEST` + leveled/tiered compaction preserving snapshots, refcounted `StorageSnapshot`, atomic `ApplyBatch`, `--storage-engine` config) | `internal/storage`, `internal/kv`, `internal/config`, `internal/server`, `docs/STORAGE_ENGINE.md` |
| **2. Range & Prefix Scans** | 2 | `Scan`, `ScanPrefix`, reverse scan, cursor pagination tokens, max response byte limits, linearizable `ReadIndex` barrier, Protobuf + Buf codegen, CLI/Client | `api/proto/raftkv/v1`, `gen/`, `internal/kv`, `internal/server`, `pkg/client`, `cmd/raftkv` |
| **3. Atomic Multi-Key Transactions** | 2 | Single-entry replicated `Txn` (`checks` + `puts`/`deletes` + `abort_on_fail`), deterministic conflict/dedup evaluation, size limits, client/CLI APIs | `api/proto/raftkv/v1`, `internal/kv`, `internal/server`, `pkg/client`, `docs/TRANSACTIONS.md` |
| **4. Snapshot Performance Optimization** | 3 | Non-blocking `StorageSnapshot` capture at exact `(index, term)`, background encoding + streaming persistence outside `applyExecMu`, bounded memory, measured before/after | `internal/storage`, `internal/kv`, `internal/server` |
| **5. Resumable Snapshot Transfers** | 3 | Transfer IDs, chunk offsets, per-chunk + total CRC32C, disk staging & resume handshake, stale/duplicate/corrupt chunk rejection, orphan GC | `api/proto/raftkv/v1`, `internal/transport`, `internal/raft`, `internal/snapshot`, `docs/SNAPSHOT_TRANSFER.md` |
| **6. Security Enhancements** | 4 | Hot token rotation, expiry/revocation, RBAC (`read`/`write`/`admin`), token-bucket rate & concurrency limits, admin HTTP auth/config, structured audit log, cert expiry monitor + TLS hot reload | `internal/security`, `internal/server`, `internal/config`, `docs/SECURITY.md` |
| **7. Advanced Observability** | 4 | Raft/Storage/Client/Snapshot Prometheus metrics (low-cardinality), alert rules, updated Grafana dashboards, request correlation & structured error logs | `internal/metrics`, `internal/storage`, `deploy/grafana`, `deploy/prometheus` |
| **8. Advanced Testing** | 5 | Storage crash/compaction/disk-full tests, txn conflict tests, resumable snapshot fault tests, extended Porcupine linearizability (incl. Scan + Txn), 5 new fuzzers | `internal/storage`, `internal/raft`, `test/chaos`, `test/linearizability` |
| **9. Performance & Scalability** | 5 | Extended `raftkv-bench` (Memory vs LSM, random/seq, scans, txns, compaction under load, memory/CPU/disk amp), repeatable runs in `docs/BENCHMARKS.md` | `cmd/raftkv-bench`, `docs/BENCHMARKS.md` |
| **10. Deployment & Ops** | 6 | Kubernetes `StatefulSet`, headless/client Services, PVC/ConfigMap/Secret/PDB/probes/anti-affinity, Helm chart, `docs/OPERATIONS.md` | `deploy/k8s`, `deploy/helm`, `docs/OPERATIONS.md` |
| **11. API, CLI & Docs** | 6 | Scan/Txn/Diagnostics/Stats/Verify CLI & Go SDK examples, final `README.md`, `DESIGN_DECISIONS.md`, `CHANGELOG.md` | `pkg/client`, `cmd/raftkv`, `README.md`, `docs/*` |

---

## 3. Testing & Acceptance Strategy

- Every phase follows strict incremental verification: unit tests -> integration tests -> fault-injection/crash tests -> `gofumpt` -> `golangci-lint run ./...` -> `go vet ./...` -> `go test -race ./...` (with `goleak.VerifyTestMain` on new packages).
- No feature is marked complete until its tests pass without weakening invariants or fabricating benchmarks.
