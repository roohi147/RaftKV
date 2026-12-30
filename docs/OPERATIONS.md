# RaftKV 2.0 Operations Guide

> [!NOTE]
> **Single-Host Docker Compose vs. Multi-Host HA:** The provided `deploy/compose/docker-compose.3node.yml` and `docker-compose.5node.yml` run all containers on a single host using local loopback/bridge networking. They verify failover, replication, and monitoring workflows locally, **not** cross-machine fault tolerance. For production-style hardware fault isolation, deploy pods across separate physical hosts/failure domains using `deploy/k8s` or `deploy/helm/raftkv` with `podAntiAffinity`.

---

## 1. Initial Cluster Formation

- **Docker Compose (local simulation):**
  ```bash
  docker compose -f deploy/compose/docker-compose.3node.yml up -d --build
  ```
- **Kubernetes (`kustomize` or `helm`):**
  1. Populate mTLS secret `raftkv-tls` (`ca.crt`, `tls.crt`, `tls.key`) and RBAC secret `raftkv-auth` (`tokens.yaml`) based on [secret-example.yaml](../deploy/k8s/secret-example.yaml).
  2. Apply manifests:
     ```bash
     kubectl apply -k deploy/k8s
     ```
     Or install via Helm:
     ```bash
     helm upgrade --install raftkv deploy/helm/raftkv -n raftkv --create-namespace
     ```
  - `podManagementPolicy: Parallel` ensures `raftkv-0`, `raftkv-1`, `raftkv-2` resolve via the `raftkv-headless` service and elect an initial leader without deadlocking `OrderedReady`.
  - `/var/lib/raftkv/data` is pre-created in the distroless image for UID/GID `65532:65532` (`nonroot`). If upgrading an older root-owned Docker volume, reset volumes with `docker compose down -v`.
  - Note: on hosts lacking `docker`, `kubectl`, or `helm` binaries, YAML syntax, Grafana JSON, and ConfigMap schema alignment are validated offline, while live container/pod scheduling tests require an environment with those orchestrators installed.

---

## 2. Dynamic Node Joining (Learner -> Voter)

Never pass `--bootstrap` when adding a new node to an existing cluster; `--bootstrap` is only for initial cluster creation on empty nodes.

1. Start the new `raftkv-server` with an empty `--data-dir`, `--bootstrap=false`, and existing cluster peer list:
   ```bash
   raftkv-server --node-id=n4 --raft-addr=n4:7001 --client-addr=n4:8001 --admin-addr=n4:9001 \
     --peers=n1=n1:7001,n2=n2:7001,n3=n3:7001 --data-dir=/var/lib/raftkv/data
   ```
2. Add it first as a **non-voting learner** so catch-up/InstallSnapshot never shifts quorum temporarily:
   ```bash
   raftkv --addrs=n1:8001 add-node n4 n4:7001 --learner
   ```
3. Once `raftkv status` shows `n4`'s replication caught up, promote it to voter:
   ```bash
   raftkv --addrs=n1:8001 add-node n4 n4:7001
   ```

---

## 3. Node Replacement & Removal

1. Before permanently deleting a healthy or replaced member, remove its old peer ID:
   ```bash
   raftkv --addrs=n1:8001 remove-node n4
   ```
2. If replacing a Kubernetes pod (`raftkv-2`) with lost PVC data while the remaining 2 nodes hold quorum:
   - Delete the corrupted PVC or re-provision the pod with an empty volume **and `--bootstrap=false`**, or keep the existing member ID and let the leader transfer the latest resumable snapshot automatically once `raftkv-2` rejoins.
   - Never reuse a node ID with wiped persistent storage AND `--bootstrap` while holding live cluster identity without careful leader snapshotting; RaftKV rejects stale vote/log conflicts safely, and if persistent identity was wiped, replacing via `remove-node` + fresh node ID is safest.

---

## 4. Persistent Storage Layout

Each `--data-dir` contains separate layers with distinct ownership:
- `wal/`: Raft consensus WAL (`wal-*.log`). Owns Raft `HardState` (term, votedFor, commitIndex) and uncommitted/committed log entries.
- `snapshots/`: Atomic Raft state-machine snapshots (`snap-<term>-<index>.snap`) and resumable `staging/` partial chunks (`xfer-*.part` / `xfer-*.meta`).
- `engine/` (when `--storage-engine=lsm`): LSMEngine internal storage WAL (`wal/*.lsm`), immutable SSTables (`sst/*.sst`), and `MANIFEST` (`MANIFEST`). Only populated after Raft commitment & deterministic `ApplyAt`.

**Important:** Raft WAL guarantees consensus durability; LSMEngine WAL guarantees memtable durability between L0 SSTable flushes. `PersistedApplied` skips redundant replay across restarts when `CommandIndex <= persistedIdx`.

---

## 5. Backup & Restore

1. Download a linearizable snapshot (`appliedIdx`, `appliedTerm`, state-machine bytes, membership) without blocking normal applies:
   ```bash
   raftkv --addrs=127.0.0.1:8001 backup -o cluster-backup.snap
   ```
2. Verify snapshot integrity before disaster use:
   ```bash
   raftkv verify-backup -f cluster-backup.snap
   ```
3. Boot a fresh single-node recovery instance from a backup:
   ```bash
   raftkv-server --node-id=n1 --raft-addr=127.0.0.1:7001 --client-addr=127.0.0.1:8001 \
     --peers=n1=127.0.0.1:7001 --data-dir=./recovered-data --bootstrap --restore=cluster-backup.snap
   ```

---

## 6. Rolling Upgrades

1. Confirm `PodDisruptionBudget` (`maxUnavailable: 1`) is active so Kubernetes never drains two nodes simultaneously.
2. When upgrading the active leader gracefully:
   - `raftkv-server` automatically invokes `TransferLeadership` on `SIGTERM` before draining gRPC servers and flushing the WAL (`terminationGracePeriodSeconds: 30`), OR manually run `raftkv transfer-leader` first.
3. Wait for the upgraded pod's `GET /readyz` to return `200 OK` (verifying known leader + startup catch-up) before moving to the next pod.

---

## 7. Security Rotation & Disaster Quorum Recovery

- **Zero-downtime token rotation:** Edit `tokens.yaml` (or update the mounted Kubernetes Secret). `TokenStore` polls on `auth.token_reload_interval` (default `5s`), or reload immediately via `POST /admin/reload` with an `admin` token.
- **Zero-downtime mTLS cert rotation:** Update `tls.crt`/`tls.key`/`ca.crt`. `CertReloader` swaps certs on `tls.reload_interval` (default `30s`) and monitors expiry via `GET /admin/certs` and near-expiry logs (`tls.expiry_warn_window`).
- **Quorum loss (majority permanently destroyed):** Raft cannot make progress without a majority of voters. Recover from the surviving node's latest `raftkv backup` snapshot via `--restore` into a clean new single-node cluster, then scale back up with `add-node`.

---

## 8. Monitoring & Alerts

- Scrape `:9001/metrics` across all nodes (configured automatically via `deploy/prometheus/prometheus.3node.yml`, `prometheus.5node.yml`, and Kubernetes `prometheus.io/scrape` pod annotations).
- Import [deploy/grafana/dashboard.json](../deploy/grafana/dashboard.json) and load alert rules from [deploy/prometheus/alerts.yml](../deploy/prometheus/alerts.yml) (covering `RaftKVNoLeader`, `RaftKVMultipleLeaders`, `RaftKVHighAppliedLag`, `RaftKVFollowerReplicationLag`, `RaftKVSnapshotTransferFailures`, and `RaftKVLSMImmutableBacklog`).
