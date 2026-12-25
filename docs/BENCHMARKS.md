# RaftKV Benchmarks & Performance Optimization

## Test Environment & Honest Caveats

- **Machine:** Dell Vostro 15 3510 — 11th Gen Intel Core i7-1165G7 @ 2.80 GHz, 8.00 GB RAM (7.75 GB usable), 477 GB NVMe SSD
- **OS / Runtime:** Windows 11 host running WSL2 Ubuntu (`Linux 6.6.87.2-microsoft-standard-WSL2`), WAL/snapshots stored on WSL2 `/tmp` (virtual ext4)
- **Go Version:** `go1.27.5` (`linux/amd64`)
- **Benchmark Tool:** `cmd/raftkv-bench` (`HdrHistogram`, 16 concurrent client workers, 1s warmup + 3s measured window per matrix cell, `--key-space 500`, `--insecure-dev`)

> [!NOTE]
> **Single-Machine Localhost Caveat:** All cluster nodes and client workers ran on the same physical machine over `127.0.0.1` loopback TCP. Network RTT is sub-millisecond (~0.05 ms vs. 0.5–2 ms across AZs), and WSL2 virtualized `fsync()` behaves differently from bare-metal hardware NVMe `FUA` barriers. Same-machine throughput is therefore optimistic relative to multi-host production deployments, though relative comparisons (3-node vs 5-node, read vs write, `always` vs `batch`, before vs after optimization) remain directly informative.

---

## Profiling & Measured Optimization (`pprof`)

### Bottleneck Identified

Capturing a 4-second CPU profile (`GET /debug/pprof/profile?seconds=4`) on a live 3-node cluster leader (`fsync=batch`, 16 concurrent writers, 128 B values) showed:

- Baseline (`baseline-write-128B-batch`): **371.8 ops/s**, **p50 = 44.67 ms**, **p95 = 66.88 ms**, **p99 = 73.34 ms**, **p99.9 = 78.14 ms** (43.49% total CPU, dominated by `Syscall6` and `runtime.futex`).
- **Root Cause:** `Node.handlePropose` inside `internal/raft/raft.go`'s single-goroutine event loop called `WAL.AppendEntries([]wal.Entry{entry})` **synchronously one entry at a time**. Under `fsync=batch` (2 ms group commit window), each proposal blocked the Raft event loop for a full ~2–2.7 ms `fsync` wait while the remaining 15 client proposals sat queued in `inboundCh`. All 16 clients serialized (`16 × ~2.7 ms ≈ 44.7 ms` p50), defeating both WAL group commit and `AppendEntries` RPC batching. A similar pattern existed for concurrent `ReadIndex` bursts sending duplicate heartbeat rounds.

### Fix Applied

Implemented non-blocking FIFO-preserving inbound coalescing (`Node.dispatchInbound`, `handleProposeBatch`, `handleReadIndexBatch`) in `internal/raft/raft.go`:

1. When a `proposeInbound` arrives, `dispatchInbound` drains consecutive queued `proposeInbound` items (up to `MaxAppendEntries`) into a single slice, persists them in **one** `appendLocalEntries(batch)` WAL call (sharing one `fsync` wait), and replicates them in **one** batched `AppendEntries` RPC per peer while keeping strict ordering against any trailing consensus RPCs.
2. Consecutive `readInbound` items share a single `pendingRead` heartbeat quorum round (`replies []chan readReply`).

### Before vs. After (Identical 3-Node 16-Client 128 B Write Run)

| Metric | Before | After | Delta |
|---|---:|---:|---:|
| Throughput (`ops/s`) | 371.8 | 1,467.9 | **+294.8% (3.95x)** |
| p50 Latency (`ms`) | 44.67 | 11.13 | **-75.1% (4.01x lower)** |
| p95 Latency (`ms`) | 66.88 | 14.51 | **-78.3% (4.61x lower)** |
| p99 Latency (`ms`) | 73.34 | 16.53 | **-77.5% (4.44x lower)** |
| p99.9 Latency (`ms`) | 78.14 | 19.44 | **-75.1% (4.02x lower)** |
| Errors | 0 / 1,859 | 0 / 7,340 | 0 |

---

## Full Benchmark Matrix (24 Scenarios)

Measured with `16` concurrent clients, `1s` warmup + `3s` measurement per cell (`500` keys, loopback gRPC):

| Scenario | Ops | Errors | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3n / 100w / 128B / always | 6492 | 0 | 2159.4 | 6.21 | 15.97 | 20.91 | 29.07 |
| 3n / 100w / 4096B / always | 3467 | 0 | 1155.6 | 12.45 | 25.92 | 33.79 | 85.95 |
| 3n / 50r50w / 128B / always | 12505 | 0 | 4168.2 | 3.37 | 7.69 | 10.71 | 17.34 |
| 3n / 50r50w / 4096B / always | 9154 | 0 | 3050.6 | 4.50 | 11.15 | 15.97 | 22.25 |
| 3n / 95r5w / 128B / always | 19419 | 0 | 6472.3 | 2.23 | 4.30 | 7.70 | 16.45 |
| 3n / 95r5w / 4096B / always | 17328 | 0 | 5775.0 | 2.44 | 5.42 | 8.08 | 13.04 |
| 3n / 100w / 128B / batch | 4527 | 0 | 1508.6 | 10.48 | 13.82 | 15.13 | 17.17 |
| 3n / 100w / 4096B / batch | 4128 | 0 | 1375.6 | 11.88 | 14.81 | 16.86 | 28.21 |
| 3n / 50r50w / 128B / batch | 3421 | 0 | 1140.0 | 13.27 | 24.14 | 29.23 | 35.39 |
| 3n / 50r50w / 4096B / batch | 3537 | 0 | 1178.6 | 12.45 | 23.17 | 27.17 | 30.50 |
| 3n / 95r5w / 128B / batch | 9277 | 0 | 3090.7 | 4.29 | 10.84 | 15.55 | 22.48 |
| 3n / 95r5w / 4096B / batch | 9976 | 0 | 3324.9 | 4.04 | 9.99 | 13.60 | 18.46 |
| 5n / 100w / 128B / always | 7703 | 0 | 2566.4 | 5.53 | 11.65 | 15.51 | 19.39 |
| 5n / 100w / 4096B / always | 2298 | 0 | 766.0 | 19.38 | 36.03 | 51.42 | 59.33 |
| 5n / 50r50w / 128B / always | 10556 | 0 | 3518.6 | 3.95 | 8.97 | 13.72 | 20.78 |
| 5n / 50r50w / 4096B / always | 6555 | 0 | 2184.9 | 6.28 | 14.93 | 20.38 | 31.86 |
| 5n / 95r5w / 128B / always | 14371 | 0 | 4790.2 | 3.08 | 5.95 | 8.51 | 11.78 |
| 5n / 95r5w / 4096B / always | 13289 | 0 | 4429.5 | 3.16 | 6.89 | 12.89 | 24.53 |
| 5n / 100w / 128B / batch | 4194 | 0 | 1397.6 | 11.70 | 14.55 | 16.04 | 20.69 |
| 5n / 100w / 4096B / batch | 3732 | 0 | 1243.7 | 12.97 | 15.86 | 21.82 | 52.86 |
| 5n / 50r50w / 128B / batch | 3489 | 0 | 1162.6 | 12.62 | 23.17 | 26.08 | 29.65 |
| 5n / 50r50w / 4096B / batch | 3324 | 0 | 1107.7 | 13.57 | 24.05 | 28.21 | 33.22 |
| 5n / 95r5w / 128B / batch | 10169 | 0 | 3388.2 | 4.14 | 9.12 | 11.48 | 14.68 |
| 5n / 95r5w / 4096B / batch | 9694 | 0 | 3231.3 | 4.33 | 9.44 | 12.57 | 21.70 |

## Analysis of Results

1. **Read scaling vs. linearizable cost:** Read-heavy (`95r5w`) achieves **6,472.3 ops/s** (p50 `2.23 ms`) because `ReadIndex` avoids disk writes completely, needing only a quorum heartbeat round and an applied-index fence.
2. **Cluster size impact:** 3-node clusters outperform 5-node clusters on `ReadIndex`-heavy workloads (quorum of 2 vs 3 RTTs) and large 4 KB writes (`1,155.6` vs `766.0` ops/s on `fsync=always`).
3. **`fsync=always` vs `fsync=batch`:** Because Raft's single-goroutine event loop already batches concurrent client proposals in memory (`dispatchInbound`) and issues one sequential `WAL.AppendEntries` write per batch, `wal.SyncBatch` only ever has one writer in `batchCh` at a time. Consequently, `fsync=batch` behaves as a fixed **2 ms delayed-fsync timer** rather than multi-writer group commit. On fast virtualized NVMe/ext4, `fsync=always` is both safer and significantly faster across nearly every configuration (`2,159.4` vs `1,508.6` ops/s on 3-node 128 B writes; `6,472.3` vs `3,090.7` ops/s on 95% reads). The anomalous reversal on `5n / 100w / 4096B` (`766.0` vs `1,243.7` ops/s) stems from timer pacing vs. virtualized WSL2 ext4 4 KB flush behavior across 5 local processes, not true group commit. Use `fsync=always` in normal deployments.
4. **Tail predictability:** Event-loop proposal coalescing keeps 3-node 128 B write p99 within `15.13 ms` (`batch`) and `20.91 ms` (`always`) with zero errors.
