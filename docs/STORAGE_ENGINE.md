# RaftKV Storage Engine (`internal/storage`, `internal/kv`)

RaftKV decouples the deterministic Raft replicated state machine (`kv.Store`) from its concrete key-value backend through the `storage.Engine` interface (`internal/storage/engine.go`).

---

## 1. Persistence Boundary: Consensus WAL vs. Storage Engine WAL

RaftKV maintains **two strictly independent write-ahead logs** with clear, non-overlapping responsibilities:

| Layer | Location | Owned Data | Purpose |
|---|---|---|---|
| **Raft Consensus WAL (`internal/wal`)** | `<data_dir>/wal/wal-*.log` | Raft `HardState` (`term`, `votedFor`, `commitIndex`), replicated log `Entry` frames, `SnapshotMarker` | Consensus safety & log durability (Fig. 2). Never conflated with storage engine internals. |
| **LSMEngine Storage WAL (`internal/storage`)** | `<data_dir>/engine/wal/wal-*.lsm` | Pending Memtable `ApplyBatch` mutations (`seq`, `kind`, `rawKey`, `value`) | Crash recovery of un-flushed Memtable entries for the state-machine LSM tree. Deleted once flushed to an SSTable in `MANIFEST`. |

### Deterministic Crash-Recovery Invariant (`Store.ApplyAt` + `PersistedApplied`)
Suppose a node using `LSMEngine` crashes after applying Raft index `105` into `LSMEngine` while the latest Raft snapshot is at index `100`:
- `kv.Store` stores user keys in namespace `\x01` and internal metadata (`__raft/applied`, `__raft/membership`, `__raft/dedup/<clientID>`) in disjoint namespace `\x00` atomically inside each `ApplyBatch`.
- On restart, `NodeRuntime` compares `latestSnap.Header.Index` against `kvStore.PersistedApplied()`:
  - If `latestSnap.Header.Index > persistedIdx` (snapshot ahead of engine, e.g. `--restore` or `InstallSnapshot`), `kvStore.RestoreAt` replaces engine contents cleanly.
  - Otherwise `LSMEngine` retains state up through `persistedIdx`. As Raft replays committed WAL entries `snapIdx+1 .. commitIndex`, `handleApplyMsg` skips entries `<= persistedIdx` idempotently (updating only in-memory `appliedIdx` and waiters) so historical `CAS`/dedup operations are never re-executed against newer state.

---

## 2. Engine Implementations

### A. `MemoryEngine` (`internal/storage/memory.go`)
- Backed by separate **generation-tagged Copy-on-Write (COW) B-trees** (order 32) for user (`\x01`) and system (`\x00`) namespaces.
- **`O(log N)`** point writes/lookups/deletes and **`O(log N + K)`** ordered forward & reverse range scans without full-dataset sorting.
- **`O(1)` non-blocking snapshots:** `Snapshot()` increments `tree.gen` and captures immutable root pointers; subsequent mutations clone only nodes along modified root-to-leaf paths.
- Default (`--storage-engine=memory`) for lightweight development and full backward compatibility.

### B. `LSMEngine` (`internal/storage/lsm.go`)
Enable via `--storage-engine=lsm` (`RAFTKV_STORAGE_ENGINE=lsm`, YAML `storage_engine: lsm`).

1. **Internal Key & MVCC Ordering:** `(rawKey ASC, seq DESC)` with `kind` (`value` = 1, `delete` tombstone = 2). Lookup seeks `(rawKey, readSeq)` so newer versions and tombstones shadow older SSTables cleanly, and point-in-time `StorageSnapshot` handles see consistent historical views at `snapSeq`.
2. **Memtable (`internal/storage/memtable.go`):** Concurrency-safe skiplist (max height 12). Rotates to immutable queue when `approxBytes >= lsm_memtable_bytes` (default `4 MiB`), applying write backpressure when queued immutable memtables reach `DefaultLSMMaxImmutableMemtables` (4).
3. **LSM WAL (`internal/storage/lsm_wal.go`):** CRC32C-checksummed frames (`[len uint32][crc32c uint32][type uint8][batch payload]`). Recovers valid batches on startup, truncates a torn tail on the final WAL segment, and refuses mid-log corruption (`ErrCorruptWAL`). Controlled by `--lsm-sync-wal` (default `true`).
4. **SSTables, Sparse Index & Bloom Filters (`internal/storage/sstable.go`, `bloom.go`):**
   - Immutable `.sst` files written atomically (`*.tmp -> fsync -> rename -> syncDir`).
   - Layout: `4 KiB`-target **Data Blocks** (each trailing with `crc32c`) -> **Sparse Index Block** (`lastKey`, `lastSeq`, `offset`, `len`, `crc32c`) -> **Bloom Filter Block** (double hashing, configurable `--lsm-bloom-fp-rate` default `0.01`, `crc32c`) -> **56-byte Footer** (`RKVSST01`, section offsets, counts, `maxSeq`, `crc32c`).
   - Correctness never depends on a Bloom filter false positive; negatives safely bypass disk block reads only within `[MinKey, MaxKey]` when guaranteed absent.
5. **MANIFEST & Background Compaction (`internal/storage/manifest.go`, `lsm.go`):**
   - CRC32C-protected atomic `MANIFEST` records live L0/L1 tables, sequence numbers, and WAL boundaries. Orphan `.tmp` or unmanifested `.sst` files left by crashes are removed cleanly on `OpenLSM`.
   - When `len(L0) >= lsm_compaction_trigger` (default `4`) or `Compact()` is invoked, background compaction merges L0 + L1 into sorted non-overlapping L1 SSTables, reclaiming overwritten versions and tombstones only below `minActiveSnapSeq`.
   - Reference-counted `tableRef` ensures SSTables remain open and un-unlinked until all pinned `StorageSnapshot` instances call `Release()`.
