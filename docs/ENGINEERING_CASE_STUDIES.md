# RaftKV Engineering Case Studies

This document walks through three real defects uncovered and fixed during the RaftKV hardening audit on `feat/raftkv-production-hardening`, linking symptoms directly to Raft/storage invariants and regression tests.

---

## Case Study 1: Snapshot Fallback Pinning (`TestSlowSnapshotOver1SecCompletes`)

### Observable Symptom
Under slowed/lossy RPC delivery where a leader had already compacted its log (`snapshotIndex == lastLogIndex`) and a lagging follower timed out on repeated `AppendEntries` probes at `nextIndex = snapshotIndex + 1`, the follower remained stuck without ever receiving an `InstallSnapshot` RPC (`failures=39`, repeated timeout warnings).

### Root Cause
In `Node.handleAppendEntriesResp` ([internal/raft/raft.go](../internal/raft/raft.go)):
- When `becomeLeader()` initializes `nextIndex[peer] = lastIdx + 1` and `matchIndex[peer] = 0`, if the leader later compacts up to `lastIdx`, `nextIndex[peer]` is `snapshotIndex + 1` and `prevLogIndex` is `snapshotIndex`.
- On any transport/timeout error (`m.err != nil`), the rollback floor was computed as:
  ```go
  floor := max(m.prevLogIndex+1, n.matchIndex[m.peerID]+1)
  ```
- Because `prevLogIndex == snapshotIndex`, `prevLogIndex + 1` kept `floor` pinned at `snapshotIndex + 1`. Consequently, `replicateToPeer` evaluated `nextIdx <= n.snapshotIndex` as `false` forever and never invoked `maybeSendSnapshot(peerID)`.

### Why It Was Difficult
1. The rollback guard `m.prevLogIndex + 1` was originally written to avoid rolling `nextIndex` backward below entries already sent on transient network timeouts when a follower was healthy.
2. In simulated clusters without compaction (`snapshotIndex == 0`), rolling `nextIndex` to `1` never needed `InstallSnapshot`; the bug only surfaced when **both** conditions held simultaneously: compaction had discarded pre-`snapshotIndex` log entries AND an unconfirmed probe (`prevLogIndex > matchIndex`) timed out repeatedly on a congested link.

### Implemented Fix
In `Node.handleAppendEntriesResp` ([internal/raft/raft.go](../internal/raft/raft.go)), added failure-streak-aware step-back for unconfirmed probes:
- Track consecutive RPC failures per peer (`n.appendErrStreak[m.peerID]`).
- When `m.prevLogIndex > n.matchIndex[m.peerID] && n.appendErrStreak[m.peerID] >= 2`, relax `floor` by one index to `max(m.prevLogIndex, n.matchIndex[m.peerID]+1)`.
- Once `nextIndex[peer]` moves to `<= snapshotIndex`, the next `replicateToPeer` cycle enters `maybeSendSnapshot(peerID)` and ships the compacted snapshot chunk stream.

### Regression Test
Added `TestUnconfirmedAppendTimeoutFallsBackToInstallSnapshot` in [internal/raft/snapshot_test.go](../internal/raft/snapshot_test.go):
- **Pre-fix behavior:** Isolating follower `n3`, compacting leader logs past `n3`'s state, then healing `n3` with throttled `AppendEntries` timing out at `snapshotIndex+1` caused `TestUnconfirmedAppendTimeoutFallsBackToInstallSnapshot` to fail cleanly for the expected reason.
- **Post-fix behavior:** Passed 10/10 under `go test -race` and 20/20 alongside `TestSlowSnapshotOver1SecCompletes`.

### Engineering Lesson
Optimistic retry floors around `nextIndex` must distinguish **confirmed progress** (`matchIndex`) from **unconfirmed probes**. Otherwise, a log compaction boundary becomes an unreachable state transition whenever packets drop at the exact probe index.

---

## Case Study 2: `CheckQuorum` Spurious Step-Downs and Large-Request Replication Stalls

### Observable Symptom
During `TestMaxSizePutAndCASReplication` (which replicates a 2.5 MiB `Put` and a ~5 MiB `CompareAndSwap` across 3 nodes with `fsync=always` under `-race`), leaders intermittently logged `WARN raft: leader lost quorum, stepping down`, churning across multiple terms (`term=1..6`) and failing client calls with `FAILED_PRECONDITION: raft: leadership lost before commit`.

### Root Cause
Diagnostic instrumentation (`since_leader_ms`, `peer_ack_ms="n1:322ms(inf=1),n3:323ms(inf=1)"`) pinpointed three compounding causes:
1. **Unordered Go `select` starving buffered acks:** When `heartbeatTimer` fired alongside ready items in `n.rpcRespCh`, Go's uniform pseudo-random `select` could run `onHeartbeatTimeout()` -> `hasActiveQuorum()` before processing fresh peer acks already queued in `n.rpcRespCh`.
2. **Heartbeat suppression during multi-MB `AppendEntries`:** While a 2.5–5 MiB `AppendEntries` RPC (`AppendTimeout = 2 s`) was in flight (`inflight[peerID] == 1`) under `-race` disk sync load (`318–329 ms` RTT > `ElectionTimeoutMin = 300 ms`), `replicateToPeer` returned early when `sendHeartbeat && inflight[peerID] > 0`, sending **zero** lightweight heartbeats to refresh `lastPeerAck` or follower election timers.
3. **Transport & WAL overhead on multi-MB entries:** gRPC's default 64 KiB HTTP/2 initial stream window forced dozens of sequential `WINDOW_UPDATE` round-trips, and `WAL.AppendEntries` allocated and copied large payloads twice (`MarshalEntry` then `EncodeRecord`).

### Why It Was Difficult
- The failure occurred probabilistically (~1 in 3 runs under `-race` CPU/disk contention) and passed most fast local runs.
- Naive "fixes" like raising `ElectionTimeoutMin` or relaxing `CheckQuorum` would weaken Raft liveness or hide a partitioned leader. Even sending unrestricted empty `AppendEntries` heartbeats during in-flight replication can confuse `handleAppendEntriesResp` fast-backtracking if an empty probe overtakes an in-flight batch on HTTP/2.

### Implemented Fix
1. **Drain buffered acks first (`onHeartbeatTimeout` in [internal/raft/raft.go](../internal/raft/raft.go)):** Non-blocking drain of `n.rpcRespCh` before evaluating `hasActiveQuorum()`, plus structured `peer_ack_ms` diagnostics on step-down.
2. **Bounded lightweight keepalive heartbeats:** Added `keepaliveInflight map[string]bool` (cleared safely per term, matching only `m.reqTerm == n.currentTerm`) so `replicateToPeer` sends **at most one** concurrent zero-entry heartbeat via `sendSnapshotHeartbeatAsync` / `handleSnapshotHeartbeatResp` when `sendHeartbeat && inflight[peerID] > 0`. This keeps `lastPeerAck` and follower election timers alive over multiplexed HTTP/2 without altering `nextIndex` or `matchIndex`, while still stepping down on real network partitions (when the keepalive RPC itself times out).
3. **Single-allocation WAL encoding & HTTP/2 framing:** Added `EncodeEntryRecord` ([internal/wal/record.go](../internal/wal/record.go), [internal/wal/wal.go](../internal/wal/wal.go)) and set `InitialWindowSize(4<<20)`, `InitialConnWindowSize(8<<20)`, and `256 KiB` stream/conn buffers across [internal/transport/grpc.go](../internal/transport/grpc.go), [internal/server/runtime.go](../internal/server/runtime.go), and [pkg/client/client.go](../pkg/client/client.go).

### Regression Tests
- Verified `TestMaxSizePutAndCASReplication` and `TestConcurrent1MBWrites12Clients` across `5/5` consecutive `-race` runs (`1.12s–1.41s`, zero `leader lost quorum` step-downs).
- Added boundary and failover coverage in [test/integration/replication_large_test.go](../test/integration/replication_large_test.go) (`TestLargeRequestBoundsExactBelowAndAboveLimit`, `TestLargeRequestLeaderFailoverAndFollowerRestart`), passing 3/3 under `-race`.

### Engineering Lesson
Separating control-plane liveness (small periodic keepalive heartbeats) from data-plane replication (`max_append_bytes` batches with longer RPC timeouts) prevents head-of-line CheckQuorum false positives without compromising partition detection.

---

## Case Study 3: `LSMEngine` Manifest-Failure FD/File Leaks & WAL Rotation Rollback

### Observable Symptom
During disk-error / permission-failure audits of `LSMEngine` ([internal/storage/lsm.go](../internal/storage/lsm.go)), inducing a `saveManifest` failure after SSTable creation left newly created SSTable `.sst` files unremoved on disk with open `*os.File` readers leaked, and a failed `wal.rotate` inside `rotateMemtableLocked` permanently skipped a WAL sequence number (`nextWALNum`).

### Root Cause
1. Both `flushOldestImmutable()`, `compactL0ToL1()`, and `ReplaceAll()` built and opened immutable SSTable readers (`buildSSTable`) **before** committing the atomic `MANIFEST` swap (`saveManifest`). While the `buildSSTable` failure and `e.closed` branches manually closed and unlinked partial tables, the `if err := saveManifest(...); err != nil` branches returned early while holding open `sstableReader` handles without closing or unlinking those unmanifested files.
2. Each caller duplicated the close-and-remove loop slightly differently, allowing the `saveManifest` error exit to drift out of sync.
3. `rotateMemtableLocked()` incremented `e.nextWALNum++` before `e.wal.rotate(newWALNum)` without decrementing on error.

### Why It Was Difficult
- Normal happy-path compaction and existing crash tests (`TestLSMEngineOrphanTempSSTableAndInterruptedCompactionRecovery`) only tested crash **after** process exit (`OpenLSM` cleans unreferenced SSTables at next startup), hiding live-process file-descriptor leaks and stale open handles during transient `MANIFEST` write failures (`ENOSPC`/`EACCES`) while the engine keeps running.

### Implemented Fix
1. Extracted a single shared cleanup helper `(e *LSMEngine) discardCreatedTables(reason string, tables ...*tableRef)` in [internal/storage/lsm.go](../internal/storage/lsm.go) that safely closes `reader` and removes unmanifested `.sst` files across every abort path (`buildSSTable` failure, `e.closed`, `wal.rotate` error, and `saveManifest` error) in `flushOldestImmutable`, `compactL0ToL1`, and `ReplaceAll`.
2. Rolled back `e.nextWALNum--` in `rotateMemtableLocked()` and `ReplaceAll()` whenever `e.wal.rotate` fails.

### Regression Test
Added `TestLSMEngineCompactionManifestFailureNoFDLeakAndTombstoneSnapshotSafety` in [internal/storage/lsm_adv_test.go](../internal/storage/lsm_adv_test.go):
- Simulates `MANIFEST` creation failure during `Compact()` while an MVCC `LSMEngine.Snapshot()` holds pre-delete state.
- Verifies that `Compact()` surfaces the error cleanly, subsequent `Compact()` succeeds after write permission returns without leaking open SSTables, the pinned snapshot preserves pre-delete keys until released, and a post-release compaction reclaims obsolete versions across close and reopen.

### Engineering Lesson
Resource-acquiring storage transitions should route every error path through a single deterministic cleanup helper rather than duplicating teardown loops per error site. Testing transient disk errors inside a running process catches FD leaks that restart-only crash tests miss.
