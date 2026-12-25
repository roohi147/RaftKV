# RaftKV Architecture

> **Status:** Phase 0 Draft (will evolve as storage, Raft, gRPC, and observability layers are implemented).

## 1. Overview

**RaftKV** is a strongly consistent (linearizable), fault-tolerant distributed key-value store built on a custom Go implementation of the **Raft consensus algorithm** (Extended Raft Paper, Figure 2) with dissertation extensions (**PreVote**, **CheckQuorum**, **ReadIndex**, **Leadership Transfer**, and **Single-Server Membership Changes**).

Each node consists of four primary layers:
1. **API & Security Layer (`internal/server`, `internal/security`)**: Exposes `KVService`, `RaftService`, and `AdminService` over gRPC with TLS 1.3 mTLS, bearer-token authentication, request logging, metrics, and panic recovery interceptors, plus an HTTP admin server (`/healthz`, `/readyz`, `/metrics`, `/debug/pprof`).
2. **Consensus Layer (`internal/raft`, `internal/transport`, `internal/clock`)**: A single-goroutine event loop owning all Raft state, communicating exclusively via channels. Abstracts network I/O (`Transport`) and time (`Clock`) so the exact same state machine runs over real gRPC in production and over a deterministic, seeded simulated network in chaos/linearizability tests.
3. **Storage & State Machine Layer (`internal/wal`, `internal/snapshot`, `internal/kv`)**: A custom segmented, CRC32C-checksummed Write-Ahead Log (`internal/wal`), atomic snapshot persistence (`internal/snapshot`), and a deterministic in-memory KV state machine with client-session deduplication (`internal/kv`).
4. **Client & Tooling (`pkg/client`, `cmd/raftkv`, `cmd/raftkv-bench`)**: Leader-discovering Go client with exponential-backoff retries reusing `(client_id, seq)`, Cobra CLI, and HDR-histogram load generator.

---

## 2. System Component Diagram

```mermaid
flowchart TB
    Client["Client / CLI (pkg/client, raftkv)"] -->|gRPC + mTLS + Bearer Token| Server

    subgraph Node["RaftKV Node (raftkv-server)"]
        Server["gRPC Server & Interceptors (internal/server, internal/security)"]
        AdminHTTP["HTTP Admin (:9001): /metrics, /healthz, /readyz, /debug/pprof"]
        KV["KV State Machine + Dedup Table (internal/kv)"]
        Raft["Raft Event Loop (internal/raft) — Single Goroutine"]
        WAL["Segmented WAL (internal/wal)"]
        Snap["Atomic Snapshots (internal/snapshot)"]
        Transport["Transport Interface (internal/transport)"]
        Clock["Clock Interface (internal/clock)"]

        Server -->|Propose / ReadIndex| Raft
        Server -->|Read state| KV
        Raft -->|Persist HardState & Entries| WAL
        Raft -->|Create / Install Snapshot| Snap
        Raft -->|Apply committed entries| KV
        Raft <-->|Send / Recv RPCs| Transport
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
- **Deterministic simulation:** In tests, `Clock` uses a controllable fake clock, `Transport` uses an in-memory simulated network supporting packet loss, jitter, reordering, duplication, and asymmetric partitions, and randomness comes from an explicitly seeded `math/rand/v2` source (`RAFTKV_SEED`).
