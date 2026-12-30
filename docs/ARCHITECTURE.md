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
    Client["Client / CLI (pkg/client, raftkv)"] -->|gRPC + mTLS + Bearer Token| Server

    subgraph Node["RaftKV Node (raftkv-server)"]
        Server["gRPC Server, RBAC & Rate Limiters (internal/server, internal/security)"]
        AdminHTTP["HTTP Admin (:9001): /metrics, /healthz, /readyz, /admin/certs, /admin/reload, /debug/pprof"]
        KV["KV State Machine + Dedup + Atomic Txn (internal/kv)"]
        Engine["storage.Engine: MemoryEngine (COW B-Tree) | LSMEngine (Memtable/WAL/SSTables/Bloom)"]
        Raft["Raft Event Loop (internal/raft) — Single Goroutine"]
        WAL["Raft Segmented WAL (internal/wal)"]
        Snap["Atomic Snapshots + Resumable Staging (internal/snapshot)"]
        Transport["Transport Interface (internal/transport)"]
        Clock["Clock Interface (internal/clock)"]

        Server -->|Propose / ReadIndex| Raft
        Server -->|Read & Paginated Scan| KV
        KV -->|ApplyBatch & O(1) Snapshot| Engine
        Raft -->|Persist HardState & Entries| WAL
        Raft -->|Create / Install Snapshot| Snap
        Raft -->|Apply committed entries| KV
        Raft <-->|Send / Recv RPCs & Staged Chunks| Transport
        Clock -->|Election & Heartbeat ticks| Raft
        Server --> AdminHTTP
    end

    Transport <-->|gRPC RaftService (or SimNet in tests)| Peers["Peer RaftKV Nodes"]
```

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

## 5. Concurrency & Determinism Model

- **No shared-memory mutexes around Raft state:** Only the Raft event-loop goroutine reads or mutates `currentTerm`, `votedFor`, `log`, `commitIndex`, `lastApplied`, `nextIndex`, `matchIndex`, and membership state. External callers send requests on typed channels and await per-request response channels.
- **Offloaded I/O:** Both outbound peer RPCs (`rpcWg`) and large snapshot persistence (`SaveSnapshot` for both local compaction and received `InstallSnapshot`) execute on background goroutines and report completion via `rpcRespCh`, so heartbeats, elections, and replication continue uninterrupted during slow disk flushes.
- **Atomic state-machine snapshots (`applyExecMu -> mu`):** `NodeRuntime` captures an `O(1)` immutable `StorageSnapshot` handle (`kv.Store.CaptureImmutableSnapshot`), membership, and `(appliedIdx, appliedTerm)` together under a strict lock hierarchy (`captureStoreSnapshot`) and immediately releases locks so background encoding runs without blocking subsequent `applyWorker` entries.
- **Bounded replication & resumable streaming:** `replicateToPeer` bounds batches by both `max_append_entries` (512) and `max_append_bytes` (1 MiB, always >= 1 entry) with `raft_append_timeout` (2 s) for entry batches, derived gRPC message limits (`max(16 MiB, 2*max_value_bytes + max_key_bytes + 1 MiB)`) + tuned HTTP/2 flow-control windows (`4 MiB`/`8 MiB`), bounded one-in-flight keepalive heartbeats while large `AppendEntries` or `InstallSnapshot` RPCs run (keeping follower election timers and `CheckQuorum` alive), and `InstallSnapshot` fallback when repeated unconfirmed probes time out at `snapshotIndex`. `InstallSnapshot` negotiates offsets via `GetSnapshotTransferStatus`, validates per-chunk and total CRC32C checksums into `snapshot.StagingStore`, runs a chunk progress watchdog (`snapshot_progress_timeout`, 10 s), and installs atomically upon completion.
- **Testing & fault injection:** Raft consensus scenarios in `internal/raft` run with `FakeClock`, `SimNet`, and seeded `math/rand/v2` (`RAFTKV_SEED`); `test/chaos` and `test/linearizability` run seeded fault injection with real gRPC, separate-process `SIGKILL`, and a test-only TCP partition/delay proxy checked by both single-key (`Put`/`Get`/`Delete`/`CAS`) and multi-key (`Put`/`Delete`/`Scan`/`ScanPrefix`/conditional `Txn`) Porcupine models, plus native fuzzers across WAL, snapshot headers, staging metadata, SSTables, sparse indexes, Bloom filters, manifests, commands, and scan tokens.
