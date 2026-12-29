# RaftKV Engineering Postmortems (Bugs 1–3)

This document records the postmortems for the three large-scale replication and snapshot defects fixed on `fix/robustness`, using only directly observed failures, code paths, and measured test/benchmark results.

---

## Postmortem 1: Followers Stuck on Large Append Batches

### Symptom
When a follower rejoined after missing ~60 MB of 64 KB writes, its `applied_index` remained stuck at `0` for the entire 20 s observation window (whereas the same scenario with 1 KB values caught up normally).

### Root Cause
1. `Node.replicateToPeer` ([internal/raft/raft.go](../internal/raft/raft.go)) bounded `AppendEntries` batches only by entry count (`max_append_entries = 512`), not payload bytes. A follower catching up on `512 × 64 KB` produced a ~32 MB batch.
2. `GRPCTransport` ([internal/transport/grpc.go](../internal/transport/grpc.go)) did not configure explicit `MaxRecvMsgSize` / `MaxSendMsgSize`, leaving the gRPC 4 MiB default limit in place. The follower rejected every ~32 MB batch with `ResourceExhausted`, the leader rolled `nextIndex` back on the error response, and `replicateToPeer` rebuilt and resent the same oversized batch in an infinite loop.
3. Entry-bearing `AppendEntries` RPCs shared `raft_rpc_timeout` (`120 ms`), too short for multi-hundred-KB batches across slow disks/networks, and consecutive append failures logged nothing.

### Fix
- Added `max_append_bytes` (default `1 MiB`) in [internal/config/config.go](../internal/config/config.go); `buildAppendBatch` in [internal/raft/raft.go](../internal/raft/raft.go) caps each batch at both `max_append_entries` and `max_append_bytes` while always including **at least 1 entry** so a legal oversized single entry still makes progress.
- Derived peer/client gRPC message limits (`PeerGRPCMaxMessageBytes` / `ClientGRPCMaxMessageBytes`) as `max(16 MiB, 2*max_value_bytes + max_key_bytes + 1 MiB)` so even a worst-case `CompareAndSwap` carrying two max-size values + key fits through both client and peer gRPC channels.
- Split entry-carrying append timeout (`raft_append_timeout`, default `2 s`) from lightweight vote/heartbeat RPCs (`raft_rpc_timeout`, `120 ms`).
- Added rate-limited warnings (`peerAppendWarnInterval = 2s`) with peer, `next_index`, `prev_log_index`, failure count, and error.

### Verification & Measured Results
- **Pre-fix failure (`TestFollowerCatchUpOver4MB64KBEntries`):** timed out after `15.0s` with `restarted follower stuck catching up over 4 MB of 64 KB entries`.
- **Post-fix regression tests (`test/integration/replication_large_test.go`, `internal/raft/replication_test.go`):**
  - `TestFollowerCatchUpOver4MB64KBEntries`, `TestMaxSizePutAndCASReplication` (2.5 MiB Put & ~5 MiB CAS), `TestConcurrent1MBWrites12Clients`, and `TestBuildAppendBatchBounds` all passed.
  - Full-scale real-binary check ([scale_verification.txt](./bench/scale_verification.txt)): follower recovered from **1,040 missed 64 KiB writes (`65.0 MiB` total)** over default settings in **`3.546s`–`8.749s`** (`leader_commit=1041`, `follower_applied=1041`).

### Lesson
Protocol limits must be derived consistently end-to-end across batch builders, transport message caps, and validation checks. Whenever a batch-count cap can multiply past a transport frame limit, bound batches by bytes too and log retry loops explicitly.

---

## Postmortem 2: Large Snapshots Never Finish

### Symptom
With ~250 MB of state, an empty follower stayed at `applied_index = 0` for 30 s under default settings (`raft_rpc_timeout = 120 ms`), only succeeding when `raft_rpc_timeout` was raised to `10 s`.

### Root Cause
1. `sendInstallSnapshotAsync` enforced a single total deadline `max(RPCTimeout*5, 1s)` = **`1 s`** covering chunk streaming, follower `SaveSnapshot` disk write/`fsync`, and response. A ~250 MB transfer could not complete in 1 s, so the leader aborted and restarted from offset 0 repeatedly.
2. When a follower needed a snapshot, `replicateToPeer` returned early without sending heartbeats, letting the follower's election timer expire and preventing the follower from acking `CheckQuorum`.
3. Active snapshot transfers were not canceled when the leader stepped down, removed the peer, or stopped; and rapid compaction during a slow transfer could supersede the snapshot before transfer finished, trapping a lagging follower in a chain of new snapshots.

### Fix
- Replaced the whole-transfer deadline with a **chunk progress watchdog** (`snapshot_progress_timeout`, default `10 s`, canceling only if no chunk is accepted within the window) plus a separate post-EOF **`snapshot_install_timeout`** (`60 s`) for follower disk save.
- Added lightweight 0-entry heartbeats during active snapshot transfers (`sendSnapshotHeartbeatAsync`) via a non-advancing response path (`snapHeartbeatDoneMsg`) so `CheckQuorum` stays accurate and follower election timers stay reset without touching `nextIndex`/`matchIndex`.
- Tracked per-peer `cancel` functions in `n.snapInflight` and invoked `cancelAllSnapshots()` / `cancelSnapshot(peer)` on step-down, peer removal, and `Node.Stop()`.
- Added bounded snapshot compaction deferral during active transfers (`max(2*snapshot_threshold, 4*max_append_entries)` and `<= 256 MiB` log payload) plus explicit `512 MiB` oversize error logging.

### Verification & Measured Results
- **Pre-fix failure (`TestSlowSnapshotOver1SecCompletes`):** failed after `5.0s` while sending a slowed 5 MiB snapshot exceeding the old 1 s deadline.
- **Post-fix regression tests (`internal/raft/snapshot_test.go`):**
  - `TestSlowSnapshotOver1SecCompletes`, `TestStalledInstallSnapshotCancelledAndRetried`, `TestLeaderStaysLeaderDuringSlowSnapshot`, `TestInstallSnapshotInstallTimeoutPhase`, `TestInstallSnapshotCancelledOnStepDownRemoveAndStop`, `TestFollowerCatchesUpWhileWritesContinue`, and `TestOversizedSnapshotLogsClearError` all passed under `-race`.
- **Full-scale real-binary check ([scale_250mb.txt](./bench/scale_250mb.txt)):** under default timeouts (`raft_rpc_timeout=120ms`, `snapshot_progress_timeout=10s`, `snapshot_install_timeout=60s`), an empty follower (`n3`) installed a **`250.0 MiB` snapshot** (`idx=505`) and converged (`follower_applied=506`, `leader_commit=506`) in **`21.246s`**.
  - *(Note during Phase 7 testing, replacing `bytes.Buffer`'s power-of-2 growth in `GRPCTransport.InstallSnapshot` with exact-size chunk assembly also eliminated a 512 MiB allocation spike on 250+ MiB streams that caused Linux OOM kills on a 3.7 GiB VM.)*

### Lesson
Large transfers cannot share a fixed wall-clock RPC deadline with small heartbeats—use liveness/progress timeouts for streaming, keep control-plane heartbeats flowing alongside bulk transfers, and tie cancellation to ownership lifecycle (`stepDown`, `RemovePeer`, `Stop`).

---

## Postmortem 3: Snapshots Block the Raft Event Loop

### Symptom
When saving ~200 MB snapshots, the Raft leader dropped heartbeats long enough to lose leadership (`CheckQuorum` step-downs / extra leader elections) and caused ~1.1 s p99.9 write tail spikes. Under our 64 MiB large-state benchmark on `df85f38` ([large_state_before.txt](./bench/large_state_before.txt)), 3-run median write throughput dropped to **102.4 ops/s** with **p99.9 = 5,959.68 ms** (`4,452.35–7,958.53 ms`) and **1–2 leader elections** (`3–6` node `raft_leader_changes_total` increments) per 10 s run.

### Root Cause
1. `handleLocalSnapshot` and `handleInstallSnapshot` called `n.cfg.Storage.SaveSnapshot(snap)` **synchronously inside `Node.run()`**, blocking the single-goroutine Raft event loop while encoding, writing, and `fsync`ing hundreds of megabytes of snapshot data. No heartbeats, votes, or `AppendEntries` could be processed until disk I/O finished.
2. `snapshot.Store.Save` lacked mutual exclusion against concurrent overlapping saves/pruning.
3. Even after offloading `SaveSnapshot` from `Node.run()`, `handleLocalSnapshot` still copied `m.body` a second time on the event loop, and `applyWorker` still encoded/waited synchronously on periodic snapshots (measured in `TestMeasureApplyWorkerDelayDuringSnapshot`).

### Fix
- Offloaded `Storage.SaveSnapshot` from both `handleLocalSnapshot` and `handleInstallSnapshot` onto background goroutines reporting back via `rpcRespCh` (`localSnapSaveDoneMsg` / `recvSnapSaveDoneMsg`).
- Guarded local saves with `localSnapSaving` (`ErrSnapshotInProgress`) and deferred WAL compaction (`CompactWAL`) and client reply until after disk save succeeds; on failure, kept all log entries intact.
- For received `InstallSnapshot`, deferred `ApplyCh` delivery, log truncation, and `CompactWAL` until background save finishes, then re-checked `currentTerm`, `role`, `commitIndex`, and `snapshotIndex` before installing; queued overlapping `InstallSnapshot` requests into `pendingRecvSnap`.
- Serialized `snapshot.Store.Save` with `s.mu`, confirmed `WAL.SaveSnapshotMarker` safety under `w.mu`, and eliminated redundant snapshot copies (`kv.Store.Snapshot` pre-allocation, `Store.Save` direct header+body write, and removing duplicate `m.body` copy in `handleLocalSnapshot`).

### Verification & Measured Results
- **Pre-fix failure (`TestLocalSnapshotDoesNotBlockLeaderLoop`):** with `SaveSnapshot` blocked for `2.0s`, the leader lost leadership (`term 1 -> 2` / `leader_lost` failure).
- **Post-fix regression tests (`internal/raft/snapshot_test.go`, `internal/server/runtime_test.go`):**
  - `TestLocalSnapshotDoesNotBlockLeaderLoop` and `TestInstallSnapshotDoesNotBlockFollowerLoop` (2 s blocked `SaveSnapshot` while commits & heartbeats continue in the same term), `TestLocalSnapshotSaveErrorKeepsLog`, `TestSnapshotCrashRecoveryAllStages`, and `TestStopDuringBackgroundSnapshotSaveNoHangNoLeak` all passed under `-race`.
- **Full-scale 200 MiB save check ([scale_verification.txt](./bench/scale_verification.txt)):** saving a **`200.0 MiB`** snapshot (`8.113s` on `/var/tmp`) under default `300–600 ms` election timeouts completed with **`leader_changes_delta = 0`** (`leader=n2`, `term=2`).
- **64 MiB continuous write benchmark (`df85f38` vs `after-fix`, 3 runs each on `/var/tmp`, `fsync=always`, `snapshot_threshold=1500`):**
  - Median throughput improved from **`102.4 ops/s`** (`81.3–153.3`) to **`170.0 ops/s`** (`163.5–233.3`, **+66.0%**).
  - Median p99.9 latency improved from **`5,959.68 ms`** (`4,452.35–7,958.53`) to **`3,137.53 ms`** (`1,809.41–4,472.83`, **-47.4%**).
  - **Honest remaining bottleneck:** under continuous writes on a single shared virtual disk, `applyWorker` still blocks subsequent applies while encoding & awaiting periodic `SaveSnapshot` (`TestMeasureApplyWorkerDelayDuringSnapshot`), and concurrent WAL `fsync=always` flushes compete with large snapshot writes for the same disk queue (`1` election still occurred in 2 of 3 continuous-write runs).

### Lesson
A single-goroutine state machine stays responsive only if **every** blocking disk and network operation is pushed off the event loop—while still verifying state invariants (`term`, `role`, `commitIndex`, `snapshotIndex`) when async completions return.
