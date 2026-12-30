# RaftKV Leader Failure & Recovery Demo Guide

This guide documents the modular failure-and-recovery demonstration under `demos/leader-failure/` (alongside the monolithic 1,000-key `make demo` smoke script `scripts/demo.sh`).

---

## 1. Prerequisites

- Built binaries (`make build`) or Go `1.27.5+` on Linux, macOS, or Windows WSL2 Ubuntu.
- Free localhost TCP ports `17301–17303` (Raft), `18301–18303` (client gRPC), and `19301–19303` (HTTP admin `/readyz`, `/metrics`).

## 2. Script Overview (`demos/leader-failure/`)

| Script | Action |
|---|---|
| `01-start-cluster.sh` | Starts `n1`, `n2`, `n3` with `--storage-engine=lsm` and `--fsync=always`, waits for `/readyz` |
| `02-write-data.sh` | Writes `NUM_KEYS` (default `100`) deterministic keys (`demo-failover-001..100`) |
| `03-find-leader.sh` | Queries cluster `status` dynamically (no hardcoded leader ID) and records `OLD_LEADER_ID` |
| `04-kill-leader.sh` | Terminates the elected leader abruptly via `SIGKILL` |
| `05-verify-election.sh` | Polls surviving nodes until a **new** leader (`!= OLD_LEADER_ID`) is elected |
| `06-verify-data.sh` | Reads back all committed keys through surviving quorum nodes |
| `07-restart-follower.sh` | Restarts the previously killed node on its preserved `--data-dir` and waits for `/readyz` |
| `08-verify-catchup.sh` | Writes a post-failover key and verifies rejoined `applied_index >= leader_applied` |
| `99-cleanup.sh` | Gracefully stops demo nodes and removes `/tmp/raftkv-leader-demo` |
| `run-all.sh` | Runs steps `01` through `08` end-to-end with automatic exit cleanup |

## 3. Running the Demonstration

### Option A: Automated Full Run
```bash
bash demos/leader-failure/run-all.sh
```

### Option B: Step-by-Step Interactive Run
```bash
./demos/leader-failure/01-start-cluster.sh
./demos/leader-failure/02-write-data.sh
./demos/leader-failure/03-find-leader.sh
./demos/leader-failure/04-kill-leader.sh
./demos/leader-failure/05-verify-election.sh
./demos/leader-failure/06-verify-data.sh
./demos/leader-failure/07-restart-follower.sh
./demos/leader-failure/08-verify-catchup.sh
./demos/leader-failure/99-cleanup.sh
```

*(Override dataset size or workspace if needed: `NUM_KEYS=250 DEMO_DIR=/var/tmp/raftkv-demo bash demos/leader-failure/run-all.sh`.)*

## 4. Expected Signals
- Every step prints `[PASS] ...` on success or `[FAIL] ...` and exits non-zero on timeout/mismatch.
- Cleanup is always executed on exit when using `run-all.sh`, or manually via `./demos/leader-failure/99-cleanup.sh`.
