# Architecture Decision Records (ADRs)

This document records the major architectural decisions in **RaftKV**, including the problem context, chosen design, rejected alternatives, and operational trade-offs.

---

## ADR-01: Go as the Implementation Language

- **Context:** RaftKV requires deterministic concurrency primitives, low-latency gRPC/HTTP networking, systems-level file durability control (`fsync`), built-in race detection, and fast cross-platform compilation.
- **Decision:** Implement RaftKV in **Go (`1.27.5`)** with zero CGo (`CGO_ENABLED=0` for static container binaries).
- **Alternatives:**
  - *Rust:* Stronger compile-time memory guarantees, but slower iteration for async gRPC streaming + simulated network/deterministic clock testing in this build window.
  - *C++:* Manual memory management risk, no built-in equivalent to `go test -race` + `goleak` goroutine leak enforcement.
- **Consequences:** Native `-race` detector, `go.uber.org/goleak`, native fuzzing (`go test -fuzz`), first-class `log/slog` & `net/http/pprof`, and trivial distroless multi-stage Docker builds. Latency tail spikes from GC are bounded by small fixed-size buffers and coalesced log batches.

---

## ADR-02: Single-Goroutine Event Loop for Raft Core (`internal/raft`)

- **Context:** Shared-memory mutexes across election timers, incoming peer RPCs, outbound RPC callbacks, client proposals, and commit advancement frequently cause deadlocks, lock-order inversions, and stale-term race bugs.
- **Decision:** A **single dedicated goroutine (`Node.run()`)** owns ALL Raft consensus state (`currentTerm`, `votedFor`, `entries`, `commitIndex`, `members`, `nextIndex`, `matchIndex`, etc.). External callers and inbound gRPC handlers communicate strictly via typed channels (`inboundCh`, `rpcRespCh`, `appliedCh`). Outbound RPCs run in tracked goroutines (`rpcWg`) so stalled followers never block the loop, and consecutive proposals/reads coalesce in `dispatchInbound` while preserving FIFO order against non-proposal RPCs.
- **Alternatives:** Mutex-guarded `Raft` struct with condition variables (`sync.Mutex` + `sync.Cond`).
- **Consequences:** Zero lock-ordering bugs inside Raft, deterministic replay when paired with `FakeClock` + `SimNet`, and natural micro-batching of concurrent proposals into one WAL write and one `AppendEntries` RPC. Outbound peer RPCs and `SaveSnapshot` disk writes execute in background goroutines and report back via `rpcRespCh` so slow followers or large snapshot `fsync`s do not stall heartbeats or elections.

---

## ADR-03: Custom Segmented CRC32C WAL & Atomic Snapshot Engine

- **Context:** Relying on BoltDB, BadgerDB, RocksDB, or SQLite hides crash-recovery mechanics, log truncation conflicts, and compaction behind third-party abstractions.
- **Decision:** Write a custom append-only segmented WAL (`internal/wal`) using little-endian framed records with Castagnoli CRC32C (`hash/crc32`) checksums (`HardState`, `Entry`, `SnapshotMarker`) and a standalone atomic snapshot store (`internal/snapshot`, write `*.tmp` -> `fsync` file -> `rename` -> `fsync` dir).
- **Alternatives:** Embedded LSM/B-tree engines (Pebble, BoltDB, BadgerDB).
- **Consequences:** Complete transparency and control over Raft log conflict truncation (`TruncateAfter` re-persists `HardState` and `SnapshotMarker`), torn-tail truncation vs. mid-log corruption refusal, segment compaction, and zero external storage dependencies. Concurrent `snapshot.Store.Save` calls are serialized, headers + bodies stream to temp files without duplicating full bodies, and `applyExecMu -> mu` ensures snapshots/backups never pair state with a mismatched `appliedIdx`. Trade-off: active working set fits in RAM (`kv.Store` in-memory map + periodic snapshots).

---

## ADR-04: Configurable WAL `fsync` Policy (`always` vs. 2 ms `batch` Window)

- **Context:** Synchronous `fsync()` after every log write provides strict crash durability; a deferred flush window is sometimes used to amortize concurrent disk flushes.
- **Decision:** Support `--fsync=always` (fsync every write immediately before returning) as the default, alongside `--fsync=batch` (a 2 ms background flush timer inside `internal/wal`). Both policies guarantee every client ACK happens **after** disk `fsync`.
- **Alternatives:** Asynchronous buffered writes without `fsync` (unsafe on power loss — dropped committed entries violate Raft safety).
- **Consequences:** Because Raft's single-goroutine event loop already batches concurrent client proposals (`dispatchInbound`) before calling `WAL.AppendEntries`, only a single WAL writer is active at a time, making `fsync=batch` a fixed 2 ms sync delay rather than multi-writer group commit. On fast SSDs/NVMe, `fsync=always` outperforms `batch` on 128 B writes (`2,084.3` vs `1,458.0 ops/s` 3-run median in `BENCHMARKS.md`) and is recommended and enabled by default in Compose and demos.

---

## ADR-05: PreVote (§9.6) + CheckQuorum (§4.2.3)

- **Context:** In vanilla Raft Fig. 2, a partitioned follower repeatedly times out and increments its `currentTerm`. When healed, its inflated term forces the healthy cluster leader to step down and trigger unnecessary downtime. Conversely, a partitioned leader may continue believing it holds leadership while isolated.
- **Decision:** Implement **PreVote** (hypothetical `term+1` probe without mutating `currentTerm`/`votedFor` or writing WAL; rejected if receiver heard from an active leader within `election_timeout_min`) AND **CheckQuorum** (leader steps down if fewer than a majority of voters replied within `election_timeout_min`).
- **Alternatives:** Vanilla Raft elections without PreVote or CheckQuorum.
- **Consequences:** Partitioned rejoin causes zero term spikes or leadership churn. Note that `PreVote` leaves `RequestVote` faithful to Figure 2, so `TimeoutNow` leadership transfers (§3.10) bypass `PreVote` and proceed immediately.

---

## ADR-06: `ReadIndex` (§6.4) vs. Leader Clock Leases

- **Context:** Serving linearizable `Get` requests requires proving the answering node still holds cluster leadership and has applied all committed writes up to the read fence.
- **Decision:** Implement **ReadIndex**: (1) reject reads on followers with `LeaderHint`, (2) require at least one committed entry in `currentTerm`, (3) confirm leadership via a coalesced quorum `AppendEntries` heartbeat round, and (4) wait until the state machine `appliedIdx >= readIndex` before reading `kv.Store`.
- **Alternatives:** Time-bounded leader leases (avoiding read heartbeat RTTs by assuming bounded clock drift).
- **Consequences:** **100% immune to clock skew, VM pauses, and GC stop-the-world stalls** — safety rests strictly on quorum RPCs rather than physical clocks. Median 95%-read throughput reaches **5,330.3 ops/s** (2.18 ms p50) at 128 B and **7,621.9 ops/s** (1.74 ms p50) at 4 KB on 3 nodes due to read-probe coalescing.

---

## ADR-07: Single-Server Membership Changes + Non-Voting Learners (§4.1)

- **Context:** Changing cluster membership from `C_old` to `C_new` in one step risks split majorities where two disjoint quorums elect separate leaders simultaneously.
- **Decision:** Implement **single-server membership transitions** (add/remove at most one server at a time, enforced by `pendingConfigIdx > commitIndex`), joining new nodes as non-voting **`MemberLearner`** replicas until replicated within 5 entries of the leader's tail before promoting to **`MemberVoter`**, requiring a current-term commit barrier before config changes, and applying transitions immediately upon log append (rebuilding deterministically on conflict truncation).
- **Alternatives:** Two-phase Joint Consensus (`C_old,new` -> `C_new`).
- **Consequences:** Simpler single-step state transitions while eliminating split-quorum hazards and preventing newly added empty nodes from temporarily shrinking cluster availability while catching up on snapshots/logs.

---

## ADR-08: gRPC + Protocol Buffers (`KVService`, `AdminService`, `RaftService`)

- **Context:** Peer replication, client KV operations, and streaming snapshot/backup transfers benefit from typed schemas, HTTP/2 multiplexing, deadlines, and structured error details.
- **Decision:** Define versioned Protobuf v1 contracts (`api/proto/raftkv/v1`) generated via `buf`, expose structured gRPC status codes + `google.rpc.Status` details (`FAILED_PRECONDITION` + `LeaderHint`, `ABORTED` + `CompareAndSwapResponse`), and stream `InstallSnapshot` / `Backup` payloads in `1 MiB` chunks.
- **Alternatives:** Custom raw TCP framing or JSON-over-HTTP/1.1.
- **Consequences:** Strongly typed client SDK (`pkg/client`), native HTTP/2 multiplexing for pipelined `AppendEntries`, clean TLS 1.3 mTLS + bearer-token metadata interceptors, and structured leader hints without extra discovery round-trips.

---

## ADR-09: Client Session Deduplication via `(client_id, seq)` with Leader Timestamps

- **Context:** Network timeouts and leader crashes force retrying clients (`pkg/client`) to resend `Put`, `Delete`, and `CompareAndSwap` requests. Without idempotency, retried `CAS` or delayed duplicate writes break linearizability.
- **Decision:** Assign every client session a UUID v4 `client_id` and monotonic `seq`. The `kv.Store` tracks `{LastSeq, LastResult, LastActiveUnixNano}` per client inside replicated state and snapshots (including cached deterministic `CAS` mismatches). Idle sessions > 1 hour expire **deterministically** using the leader's replicated entry `TimestampUnixNano`, never follower wall-clock time.
- **Alternatives:** Best-effort at-least-once retries, or TTL expiry using local `time.Now()` during apply.
- **Consequences:** Enforces idempotent retry semantics across client retries and leader failovers (verified in duplicate-retry integration tests and 20 real-process Porcupine linearizability chaos runs), with identical state convergence across replicas regardless of clock skew.
