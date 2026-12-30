# Resumable Snapshot Transfers (`InstallSnapshot` + `StagingStore`)

RaftKV resumes interrupted `InstallSnapshot` streams across network drops and receiver restarts without re-sending already persisted snapshot prefixes.

---

## 1. Protocol & Metadata (`raft.proto`)

Each `InstallSnapshot` transfer carries:
- `transfer_id`: Unique snapshot transfer identifier (`xfer-<index>-<term>-<total_crc32c>`).
- `total_bytes` & `total_crc32c`: Exact snapshot length and overall CRC32C checksum.
- `offset`, `chunk_seq`, `chunk_crc32c`: Byte offset, sequential chunk index, and per-chunk CRC32C.

Before opening an `InstallSnapshot` stream, `GRPCTransport.SendInstallSnapshot` calls `GetSnapshotTransferStatus` on the follower:
- If the follower already staged a matching `(transfer_id, last_included_index, last_included_term, total_bytes, total_crc32c)`, streaming resumes immediately at `accepted_offset`.
- If the receiver's persisted `accepted_offset == total_bytes`, only the final `Done: true` confirmation chunk is sent.
- Legacy callers with empty `transfer_id` remain supported via the direct assembly path.

---

## 2. Receiver Staging & Safety (`internal/snapshot/staging.go`)

1. **Isolated Staging:** Incomplete chunks write to `<data_dir>/snapshots/staging/xfer-<id>.part` and atomic `.meta` checkpoints (`*.meta.tmp -> fsync -> rename`). Partially installed snapshots are never visible to `snapshot.Store.LoadLatest` or Raft state.
2. **Validation:**
   - Rejects malformed/path-traversal `transfer_id`, mismatched `transfer_id`, and `chunk_crc32c` corruption (`ErrCorruptChunk`).
   - Rejects out-of-order `offset > accepted_offset` (`ErrUnexpectedOffset`).
   - Handles duplicate chunks (`offset + len <= accepted_offset`) idempotently after verifying byte equality on disk.
3. **Bounded Temporary Storage & Cleanup:** Enforces `DefaultMaxStagingBytes` (`1 GiB`), evicts transfers superseded by a newer `last_included_index`, and cleans abandoned idle transfers past `DefaultStagingTTL` (`10 min`).
4. **Atomic Completion:** `StagingStore.Finalize` verifies exact `TotalBytes` and `TotalCRC32C`, hands verified bytes to `Handler.HandleInstallSnapshot`, and deletes staging files (`Complete`) only after Raft persists/installs the snapshot.
