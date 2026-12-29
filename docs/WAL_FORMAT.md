# RaftKV Write-Ahead Log (WAL) Format

Package: `internal/wal`

## 1. Segment Files

- Directory: `<data_dir>/wal/`
- File naming: `wal-<16-digit-zero-padded-first-index>.log`
  - Example: `wal-0000000000000001.log`
- Rotation: when the active segment size reaches or exceeds `wal_segment_size` (default `64 MiB`), the active segment is synced, closed, and a new segment is opened named with `lastEntryIndex + 1` (or `nextExpectedIndex` if no entries were written in the closed segment).
- Directory durability: whenever a new segment file is created, the parent WAL directory is `fsync`ed so the directory entry itself is durable across crashes.

## 2. Record Framing (Little-Endian)

Every record in a segment file has the exact layout:

```
+----------------+----------------+------------+-------------------+
| length (4B LE) | crc32c (4B LE) | type (1B)  | payload (N bytes) |
+----------------+----------------+------------+-------------------+
```

- `length` (`uint32`, little-endian): byte length `N` of `payload` (does **not** include the 9-byte header). Maximum allowed `length` is bounded by `MaxRecordPayloadSize` (`64 MiB`) to prevent unbounded allocation on corrupt headers.
- `crc32c` (`uint32`, little-endian): Castagnoli CRC32 (`hash/crc32.MakeTable(crc32.Castagnoli)`) computed over the concatenation `[type (1B) || payload (N bytes)]`.
- `type` (`uint8`):
  - `1` = `Entry`
  - `2` = `HardState`
  - `3` = `SnapshotMarker`
- `payload` (`N` bytes): type-specific little-endian binary encoding described below.

## 3. Payload Encodings

### 3.1 `Entry` (`type = 1`)
```
+---------------+--------------+-----------+-----------------------+-------------------+----------------+
| index (8B LE) | term (8B LE) | kind (1B) | timestamp_ns (8B LE)  | data_len (4B LE)  | data (M bytes) |
+---------------+--------------+-----------+-----------------------+-------------------+----------------+
```
- `kind`: `0` = Normal command, `1` = NoOp, `2` = ConfigChange.
- `timestamp_ns`: leader-assigned Unix nanoseconds used for deterministic client-session expiry in `internal/kv`.

### 3.2 `HardState` (`type = 2`)
```
+--------------+--------------------+--------------------+---------------------+
| term (8B LE) | commit_idx (8B LE) | voted_len (4B LE)  | voted_for (UTF-8)   |
+--------------+--------------------+--------------------+---------------------+
```
- Persists Raft `currentTerm`, `commitIndex`, and `votedFor` before replying to RPCs (Raft Figure 2).

### 3.3 `SnapshotMarker` (`type = 3`)
```
+---------------+--------------+
| index (8B LE) | term (8B LE) |
+---------------+--------------+
```
- Records the index and term of the latest persisted snapshot so startup recovery knows the WAL compaction boundary.

## 4. Crash Recovery Rules

During `wal.Open`, segments are scanned sequentially in ascending `firstIndex` order:

1. **Clean EOF:** A zero-byte read at a record boundary ends the segment cleanly.
2. **Torn tail (last segment only):** A partial header (`0 < remaining < 9`), a partial payload (`remaining < 9 + length` with `length <= MaxRecordPayloadSize`), or a CRC mismatch on the very last record whose bytes extend to EOF is treated as a mid-write crash. The WAL truncates the last segment at that record's starting offset, `fsync`s the file, logs a warning, and continues.
3. **Mid-log corruption:** Any truncation, invalid record type, oversized length, or CRC mismatch in a non-last segment—or anywhere in the last segment where additional bytes follow the bad record—causes `wal.Open` to fail with `ErrCorruptWAL` and refuse startup. Silent skipping of mid-log corruption is never allowed.

## 5. `fsync` Durability Trade-offs

- **`always` (default & recommended):** Every `AppendEntries`, `SaveHardState`, and `SaveSnapshotMarker` calls `fsync` synchronously before returning. Guarantees every acknowledged Raft RPC survives sudden power loss.
- **`batch` (2 ms deferred-fsync window):** Appends wait up to `2 ms` inside `internal/wal`'s background sync loop before calling `fsync`. Every caller still blocks until `fsync` completes before returning (preserving Raft durability-before-ack). However, because Raft's single-goroutine event loop already coalesces concurrent proposals in memory before issuing a single sequential `WAL.AppendEntries` write, only one writer pushes to `batchCh` at a time, making `batch` behave as a fixed 2 ms sync delay rather than multi-writer group commit. Use `always` in normal deployments.
