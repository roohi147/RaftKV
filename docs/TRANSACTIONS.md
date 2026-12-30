# Atomic Multi-Key Transactions (`KVService.Txn`)

RaftKV supports deterministic, serializable multi-key compare-and-mutate transactions executed as a single replicated Raft log entry (`CmdTxn`).

---

## 1. Execution & Consistency Semantics

- **Atomicity & Isolation:** All preconditions (`TxnCondition`: `EXISTS` / `NOT EXISTS` / exact `VALUE`) and all mutations (`TxnOp`: `PUT` / `DELETE`) in a `TxnRequest` are serialized into one `raftkv.v1.Command` (`COMMAND_TYPE_TXN`) and replicated via Raft.
- When committed, `kv.Store.ApplyAt` evaluates every precondition deterministically against the committed state up through `index - 1` under the state-machine lock:
  - **All conditions pass:** all mutations, client deduplication state, and `__raft/applied` execute atomically inside **one `storage.Engine.ApplyBatch`** call. Concurrent readers never see partial mutations.
  - **Any condition fails:** zero user keys are mutated; `TxnResponse{Succeeded: false, FailedKey: <key>}` returns cleanly and is cached in the dedup table for that `(client_id, seq)`.
- **Idempotent Retries & Snapshot Durability:** `pkg/client.Client.CommitTxn` allocates one `(client_id, seq)` and reuses it across retries. Cached `TxnSucceeded`, `TxnAppliedOps`, and `TxnFailedKey` are persisted in `LSMEngine` and serialized inside `KVSM` v2 snapshot bodies.

## 2. Explicit Scope & Non-Claims

- RaftKV's initial transactions provide **linearizable, serializable single-round-trip conditional batching** (similar to etcd `Txn`).
- Interactive client-side `BeginTxn()` buffers reads/writes locally and checks explicit preconditions (`IfValue`, `IfExists`, `IfAbsent`) at commit time (optimistic concurrency). RaftKV does not claim arbitrary multi-round interactive pessimistic locking or cross-shard 2PC.

## 3. Limits

- Maximum conditions per transaction: `64`
- Maximum mutations per transaction: `64`
- Maximum total payload size: derived below `min(ClientGRPCMaxMessageBytes, PeerGRPCMaxMessageBytes) - 64 KiB` so every accepted transaction fits cleanly across peer replication.
