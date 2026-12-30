# RaftKV Architecture

## 1. Overview

**RaftKV** is a strongly consistent (linearizable), fault-tolerant distributed key-value store built on a custom Go implementation of the **Raft consensus algorithm** (Extended Raft Paper, Figure 2) with dissertation extensions (**PreVote**, **CheckQuorum**, **ReadIndex**, **Leadership Transfer**, and **Single-Server Membership Changes**).

Each node consists of four primary layers:
1. **API & Security Layer (`internal/server`, `internal/security`)**: Exposes `KVService`, `RaftService`, and `AdminService` over gRPC with live-reloading TLS 1.3 mTLS (`CertReloader`), dynamic RBAC bearer-token authentication (`TokenStore`: `read`/`write`/`admin`, expiry, revocation), per-client rate limiting & concurrency caps, audit logging, panic recovery, request logging, and Prometheus metrics, plus an HTTP admin server (`/healthz`, `/readyz`, `/metrics`, `/debug/pprof/`, `/admin/certs`, `/admin/reload`).
2. **Consensus Layer (`internal/raft`, `internal/transport`, `internal/clock`)**: A single-goroutine event loop owning all Raft state, communicating exclusively via channels. Abstracts network I/O (`Transport`) and time (`Clock`) so the core consensus engine runs over real gRPC (`GRPCTransport` with resumable chunked `InstallSnapshot`) as well as `SimNet` (`FakeClock` deterministic tests in `internal/raft`, and seeded fault injection in `test/chaos` and `test/linearizability`).
3. **Storage & State Machine Layer (`internal/wal`, `internal/snapshot`, `internal/storage`, `internal/kv`)**: A custom segmented, CRC32C-checksummed Raft Write-Ahead Log (`internal/wal`), serialized atomic snapshot persistence & persistent chunk staging (`internal/snapshot`), pluggable `storage.Engine` (`MemoryEngine` COW B-tree and disk-backed `LSMEngine` with skiplist memtable, storage WAL, 4 KiB CRC SSTables, sparse index, Bloom filter, and compaction), and deterministic KV state machine supporting `Put`/`Get`/`Delete`/`CAS`, ordered `Scan`/`ScanPrefix`, single-entry atomic `Txn`, and `(client_id, seq)` deduplication (`internal/kv`).
4. **Client, Deployment & Tooling (`pkg/client`, `cmd/raftkv`, `cmd/raftkv-bench`, `deploy/`)**: Leader-discovering Go SDK + Cobra CLI (KV, Scan, Txn, ops diagnostics, `verify-backup`), HdrHistogram multi-workload benchmark generator, Docker Compose stacks, Prometheus alerts/Grafana dashboards, and Kubernetes StatefulSet / Helm chart manifests.

---

## 2. System Component Diagram

```mermaid
flowchart TB
    Client["Client API & CLI (pkg/client, cmd/raftkv)"] -->|gRPC TLS 1.3 + RBAC| Server

    subgraph Node["RaftKV Node (raftkv-server)"]
        Server["gRPC Interceptors + KVService + AdminService (internal/server, internal/security)"]
        KV["KV State Machine + Dedup + Atomic Txn (internal/kv)"]
        Storage["storage.Engine: MemoryEngine (COW B-Tree) | LSMEngine (Memtable, WAL, SSTables, Bloom)"]
        Snap["Snapshots, Log Compaction & Resumable Staging (internal/snapshot)"]
        WAL["Consensus WAL + Persistent HardState (internal/wal)"]
        Obs["Observability: Prometheus /metrics, /healthz, /readyz, /admin/*, /debug/pprof"]

        subgraph Raft["Raft Event Loop — Single Goroutine (internal/raft)"]
            Election["Leader Election + PreVote + CheckQuorum + TimeoutNow"]
            Replication["Log Replication + Batching/Pipelining + ReadIndex"]
            Membership["Single-Server Membership Changes (Learner -> Voter)"]
        end

        Transport["Transport + Clock (internal/transport, internal/clock)"]

        Server -->|Propose / ReadIndex| Replication
        Server -->|AddNode / RemoveNode / TransferLeadership| Membership
        Server -->|Lookup & Paginated Scan| KV
        KV -->|ApplyBatch & O(1) CaptureImmutableSnapshot| Storage
        Raft -->|Persist Term, VotedFor, CommitIndex, Entries| WAL
        Raft -->|Save / Compact / Install Snapshot| Snap
        Raft -->|Committed ApplyMsg| KV
        Raft <-->|AppendEntries, RequestVote, PreVote, InstallSnapshot, TimeoutNow| Transport
        Server --> Obs
        Storage --> Obs
        Raft --> Obs
    end

    Transport <-->|gRPC RaftService or SimNet| Peers["Peer RaftKV Nodes"]
```

### Component Responsibilities

| Component / Package | Responsibility |
|---|---|
| `internal/server`, `internal/security` | Client/Admin gRPC APIs, TLS 1.3 mTLS (`CertReloader`), YAML RBAC tokens (`TokenStore`), rate/concurrency limits, audit logging, HTTP admin (`/healthz`, `/readyz`, `/metrics`, `/admin/certs`, `/admin/reload`, `/debug/pprof`). |
| `internal/raft` | Deterministic single-goroutine consensus engine: elections, PreVote (§9.6), CheckQuorum (§4.2.3), replication with fast backtracking, ReadIndex (§6.4), `TimeoutNow` leadership transfer (§3.10), learner-to-voter config changes (§4.1), and log compaction coordination. |
| `internal/wal` | Segmented CRC32C consensus log (`HardState`, log entries, snapshot markers), torn-tail crash recovery, mid-log corruption refusal, `always` / `batch` fsync policies, and conflict/snapshot truncation. |
| `internal/kv`, `internal/storage` | Deterministic state machine (`Put`, `Get`, `Delete`, `CAS`, `[start, end)` `Scan`, `ScanPrefix`, single-entry atomic `Txn`, `(client_id, seq)` dedup) backed by either `MemoryEngine` (COW B-tree) or `LSMEngine` (Memtable + storage WAL + SSTables + sparse index + Bloom filter + L0->L1 compaction). |
| `internal/snapshot` | Atomic file snapshots (`.tmp -> fsync -> rename -> dir fsync`) and `StagingStore` for CRC32C-verified resumable `InstallSnapshot` chunk reception. |
| `internal/transport`, `internal/clock` | `GRPCTransport` (HTTP/2 windows, progress-watched snapshot streaming) alongside deterministic `SimNet` + `FakeClock` for fault-injected tests. |
| `internal/metrics` | Per-node Prometheus collectors (`raftkv_*`) covering consensus terms/lags, AppendEntries failures, snapshot transfers, LSM compaction, Bloom hits/misses, and security denials. |

---

## 3. Write Request Flow (`Put` / `Delete` / `CompareAndSwap`)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (pkg/client)
    participant L as Leader gRPC Server
    participant R as Leader Raft Event Loop
    participant W as Leader WAL
    participant F as Follower Nodes
    participant K as Leader KV State Machine

    C->>L: Put(key, value, client_id, seq)
    L->>L: Auth + Validate sizes + Check leadership
    alt Not Leader
        L-->>C: FAILED_PRECONDITION (LeaderHint{id, addr})
    end
    L->>R: Propose(Command{Put, key, value, client_id, seq, ts})
    R->>W: Append Entry + fsync (per policy)
    R->>F: AppendEntries(term, prevLogIndex, prevLogTerm, entries, leaderCommit)
    F->>F: Consistency check & append to Follower WAL + fsync
    F-->>R: AppendEntriesResp(success=true, matchIndex)
    R->>R: Majority matchIndex >= index (current term) -> advance commitIndex
    R->>K: Apply committed entry in log order
    K->>K: Check dedup table (client_id, seq); apply & cache response
    K-->>L: ApplyResult
    L-->>C: PutResponse (OK)
```

---

## 4. Linearizable Read Flow (`Get` via ReadIndex)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (pkg/client)
    participant L as Leader gRPC Server
    participant R as Leader Raft Event Loop
    participant F as Follower Nodes
    participant K as Leader KV State Machine

    C->>L: Get(key)
    L->>R: ReadIndex()
    R->>R: Record readIndex = commitIndex (requires committed entry in current term)
    R->>F: Broadcast Heartbeat (confirm leadership)
    F-->>R: Majority heartbeat acks
    R->>R: Wait until lastApplied >= readIndex
    R-->>L: Safe to read at readIndex
    L->>K: Lookup(key)
    K-->>L: Value / NotFound
    L-->>C: GetResponse (linearizable)
```

---

## 5. Node Recovery & Catch-Up Path

```mermaid
sequenceDiagram
    autonumber
    participant Boot as raftkv-server Startup
    participant Snap as snapshot.Store
    participant WAL as consensus wal.WAL
    participant LSM as kv.Store / storage.Engine
    participant Raft as Raft Event Loop
    participant Leader as Cluster Leader

    Boot->>Snap: LoadLatest valid CRC32C snapshot (falls back to older if corrupt)
    Boot->>LSM: Restore snapshot KV state, dedup table, and membership
    Boot->>WAL: Recover HardState + entries after snapshot index (truncate torn tail only)
    Boot->>Raft: Initialize term, votedFor, commitIndex, log, baseMembers
    Raft->>LSM: applyLoop replays committed entries up to commitIndex
    LSM->>LSM: Skip ApplyBatch if CommandIndex <= PersistedApplied() (idempotent LSMEngine recovery)
    Boot->>Boot: /readyz turns 200 OK once leader known and appliedIdx >= startupCommitIdx
    Leader->>Raft: AppendEntries (fast backtracking) or resumable InstallSnapshot chunks
    Raft->>LSM: Apply newly committed tail or atomic snapshot replacement
```

### How Crash Safety & Idempotency Work Together
1. **Snapshot boundary:** Snapshots are written atomically via `.tmp -> fsync -> rename -> dir fsync` (`internal/snapshot`). Corrupt newest snapshots automatically fall back to older valid snapshots while corrupt mid-log consensus WAL records fail startup loudly instead of silently losing committed history.
2. **Dual-WAL separation (`LSMEngine`):** Raft's `wal/` owns cluster consensus history and `HardState`, whereas `engine/wal/` owns unflushed LSM memtable writes. On startup, `LSMEngine` replays its storage WAL up to the latest committed `MANIFEST` sequence (`PersistedApplied()`), and `NodeRuntime.handleApplyMsg` skips entries with `CommandIndex <= persistedIdx` so non-idempotent re-execution never happens.
3. **Catch-up after extended downtime:** If a restarting node's logs lag behind the leader's compacted prefix (`nextIndex <= snapshotIndex`), or repeated unconfirmed probes time out at `snapshotIndex`, the leader streams chunks via `GetSnapshotTransferStatus` + `InstallSnapshot` (`StagingStore`) and replaces follower state atomically.

---

## 6. Concurrency & Determinism Model

- **No shared-memory mutexes around Raft state:** Only the Raft event-loop goroutine reads or mutates `currentTerm`, `votedFor`, `log`, `commitIndex`, `lastApplied`, `nextIndex`, `matchIndex`, and membership state. External callers send requests on typed channels and await per-request response channels.
- **Offloaded I/O:** Both outbound peer RPCs (`rpcWg`) and large snapshot persistence (`SaveSnapshot` for both local compaction and received `InstallSnapshot`) execute on background goroutines and report completion via `rpcRespCh`, so heartbeats, elections, and replication continue uninterrupted during slow disk flushes.
- **Atomic state-machine snapshots (`applyExecMu -> mu`):** `NodeRuntime` captures an `O(1)` immutable `StorageSnapshot` handle (`kv.Store.CaptureImmutableSnapshot`), membership, and `(appliedIdx, appliedTerm)` together under a strict lock hierarchy (`captureStoreSnapshot`) and immediately releases locks so background encoding runs without blocking subsequent `applyWorker` entries.
- **Bounded replication & resumable streaming:** `replicateToPeer` bounds batches by both `max_append_entries` (512) and `max_append_bytes` (1 MiB, always >= 1 entry) with `raft_append_timeout` (2 s) for entry batches, derived gRPC message limits (`max(16 MiB, 2*max_value_bytes + max_key_bytes + 1 MiB)`) + tuned HTTP/2 flow-control windows (`4 MiB`/`8 MiB`), bounded one-in-flight keepalive heartbeats while large `AppendEntries` or `InstallSnapshot` RPCs run (keeping follower election timers and `CheckQuorum` alive), and `InstallSnapshot` fallback when repeated unconfirmed probes time out at `snapshotIndex`. `InstallSnapshot` negotiates offsets via `GetSnapshotTransferStatus`, validates per-chunk and total CRC32C checksums into `snapshot.StagingStore`, runs a chunk progress watchdog (`snapshot_progress_timeout`, 10 s), and installs atomically upon completion.
- **Testing & fault injection:** Raft consensus scenarios in `internal/raft` run with `FakeClock`, `SimNet`, and seeded `math/rand/v2` (`RAFTKV_SEED`); `test/chaos` and `test/linearizability` run seeded fault injection with real gRPC, separate-process `SIGKILL`, and a test-only TCP partition/delay proxy checked by both single-key (`Put`/`Get`/`Delete`/`CAS`) and multi-key (`Put`/`Delete`/`Scan`/`ScanPrefix`/conditional `Txn`) Porcupine models, plus native fuzzers across WAL, snapshot headers, staging metadata, SSTables, sparse indexes, Bloom filters, manifests, commands, and scan tokens.
