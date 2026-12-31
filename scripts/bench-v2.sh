#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

export PATH=/usr/local/go/bin:/home/roohi/go/bin:/root/go/bin:/usr/local/bin:/usr/bin:/bin

OUT_WORKLOADS="${OUT_WORKLOADS:-${ROOT_DIR}/docs/bench/raftkv2_workloads.txt}"
OUT_OPS="${OUT_OPS:-${ROOT_DIR}/docs/bench/raftkv2_compaction_snap_recovery.txt}"
mkdir -p "$(dirname "${OUT_WORKLOADS}")" "$(dirname "${OUT_OPS}")"

go build -o bin/raftkv-server ./cmd/raftkv-server
go build -o bin/raftkv-bench ./cmd/raftkv-bench

BENCH_TMP_ROOT="${BENCH_TMP_ROOT:-/var/tmp}"
TMP_BASE="$(mktemp -d "${BENCH_TMP_ROOT}/raftkv-bench-v2-XXXXXX")"
PIDS=()
CLUSTER_ADDRS=""

stop_cluster() {
  for p in "${PIDS[@]:-}"; do
    kill "${p}" 2>/dev/null || true
    wait "${p}" 2>/dev/null || true
  done
  PIDS=()
}

cleanup() {
  stop_cluster
  rm -rf "${TMP_BASE}"
}
trap cleanup EXIT

start_cluster() {
  local nodes="$1"
  local engine="$2"
  local snap_thresh="$3"
  local lsm_mem="$4"
  local lsm_trig="$5"
  local data_root="$6"
  local base_port="$7"

  PIDS=()
  local peers=""
  local cpeers=""
  local addrs=""
  for i in $(seq 1 "${nodes}"); do
    local rp=$((base_port + i))
    local cp=$((base_port + 100 + i))
    [ -n "${peers}" ] && peers="${peers},"
    [ -n "${cpeers}" ] && cpeers="${cpeers},"
    [ -n "${addrs}" ] && addrs="${addrs},"
    peers="${peers}n${i}=127.0.0.1:${rp}"
    cpeers="${cpeers}n${i}=127.0.0.1:${cp}"
    addrs="${addrs}127.0.0.1:${cp}"
  done

  for i in $(seq 1 "${nodes}"); do
    local rp=$((base_port + i))
    local cp=$((base_port + 100 + i))
    local ap=$((base_port + 200 + i))
    ./bin/raftkv-server \
      --node-id="n${i}" \
      --raft-addr="127.0.0.1:${rp}" \
      --client-addr="127.0.0.1:${cp}" \
      --admin-addr="127.0.0.1:${ap}" \
      --peers="${peers}" \
      --client-peers="${cpeers}" \
      --data-dir="${data_root}/n${i}" \
      --bootstrap \
      --fsync=always \
      --storage-engine="${engine}" \
      --snapshot-threshold="${snap_thresh}" \
      --lsm-memtable-bytes="${lsm_mem}" \
      --lsm-compaction-trigger="${lsm_trig}" \
      --insecure-dev \
      --log-level=error \
      >"${data_root}/n${i}.log" 2>&1 &
    PIDS+=("$!")
  done

  for i in $(seq 1 "${nodes}"); do
    local ap=$((base_port + 200 + i))
    local ok=0
    for _ in $(seq 1 100); do
      if curl -fsS "http://127.0.0.1:${ap}/readyz" >/dev/null 2>&1; then
        ok=1
        break
      fi
      sleep 0.1
    done
    if [ "${ok}" -ne 1 ]; then
      echo "node n${i} failed readiness check; log:" >&2
      cat "${data_root}/n${i}.log" >&2 || true
      return 1
    fi
  done
  CLUSTER_ADDRS="${addrs}"
}

sample_cluster_metrics() {
  local nodes="$1"
  local data_root="$2"
  local base_port="$3"
  local tag="$4"
  local total_rss_kb=0
  local total_cpu_ticks=0
  local total_io_read_kb=0
  local total_io_write_kb=0
  for p in "${PIDS[@]:-}"; do
    local rss
    rss="$(awk '/VmRSS:/ {print $2}' "/proc/${p}/status" 2>/dev/null || echo 0)"
    total_rss_kb=$((total_rss_kb + rss))
    local ticks
    ticks="$(awk '{print $14+$15}' "/proc/${p}/stat" 2>/dev/null || echo 0)"
    total_cpu_ticks=$((total_cpu_ticks + ticks))
    local rbytes wbytes
    rbytes="$(awk '/^read_bytes:/ {print $2}' "/proc/${p}/io" 2>/dev/null || echo 0)"
    wbytes="$(awk '/^write_bytes:/ {print $2}' "/proc/${p}/io" 2>/dev/null || echo 0)"
    total_io_read_kb=$((total_io_read_kb + rbytes / 1024))
    total_io_write_kb=$((total_io_write_kb + wbytes / 1024))
  done
  local disk_kb
  disk_kb="$(du -sk "${data_root}" | awk '{print $1}')"
  local compact_total="0"
  local storage_disk="0"
  local kv_keys="0"
  local avg_rep_ms="0"
  local avg_snap_ms="0"
  for i in $(seq 1 "${nodes}"); do
    local ap=$((base_port + 200 + i))
    local m
    m="$(curl -fsS "http://127.0.0.1:${ap}/metrics" 2>/dev/null || true)"
    if echo "${m}" | grep -q 'raftkv_raft_role{role="leader"} 1'; then
      compact_total="$(echo "${m}" | awk '/^raftkv_storage_compactions_total / {print $2}')"
      storage_disk="$(echo "${m}" | awk '/^raftkv_storage_disk_bytes / {print $2}')"
      kv_keys="$(echo "${m}" | awk '/^raftkv_kv_keys / {print $2}')"
      avg_rep_ms="$(echo "${m}" | awk '/^raftkv_raft_append_entries_duration_seconds_sum / {s=$2} /^raftkv_raft_append_entries_duration_seconds_count / {c=$2} END {if (c>0) printf "%.3f", (s/c)*1000; else print "0"}')"
      avg_snap_ms="$(echo "${m}" | awk '/^raftkv_raft_snapshot_duration_seconds_sum / {s=$2} /^raftkv_raft_snapshot_duration_seconds_count / {c=$2} END {if (c>0) printf "%.3f", (s/c)*1000; else print "0"}')"
      break
    fi
  done
  echo "TELEMETRY ${tag}: total_rss_kb=${total_rss_kb} cpu_ticks=${total_cpu_ticks} io_read_kb=${total_io_read_kb} io_write_kb=${total_io_write_kb} total_data_dir_kb=${disk_kb} leader_keys=${kv_keys:-0} leader_compactions=${compact_total:-0} leader_storage_disk_bytes=${storage_disk:-0} avg_append_rpc_ms=${avg_rep_ms:-0} avg_snap_ms=${avg_snap_ms:-0}"
}

port_cursor=21000
next_base_port() {
  port_cursor=$((port_cursor + 400))
  echo "${port_cursor}"
}

{
  echo "# RaftKV 2.0 Workloads Benchmark ($(date -u '+%Y-%m-%dT%H:%M:%SZ'))"
  echo "# Host: $(uname -srm) | Go: $(go version) | Clients=12 | Warmup=1s | Duration=3s | Fsync=always"
  echo "# Storage Mount: $(df -PT "${TMP_BASE}" | tail -n 1 | awk '{print $2, $1, $7}')"
  echo ""

  for engine in memory lsm; do
    echo "=== Engine: ${engine} (3-node) ==="
    for run in 1 2 3; do
      d="${TMP_BASE}/3n-${engine}-r${run}"
      mkdir -p "${d}"
      bp="$(next_base_port)"
      start_cluster 3 "${engine}" 50000 1048576 4 "${d}" "${bp}"
      echo "-- Run ${run} --"
      ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload write --pattern random --insecure-dev --label "${engine}-3n-rand-write-r${run}"
      ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload write --pattern seq --insecure-dev --no-header --label "${engine}-3n-seq-write-r${run}"
      ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload read --pattern random --insecure-dev --no-header --label "${engine}-3n-rand-read-r${run}"
      ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload read --pattern seq --insecure-dev --no-header --label "${engine}-3n-seq-read-r${run}"
      ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload mixed --read-ratio 0.5 --pattern random --insecure-dev --no-header --label "${engine}-3n-mixed-r${run}"
      ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload scan --scan-limit 50 --pattern seq --insecure-dev --no-header --label "${engine}-3n-scan-r${run}"
      ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload scan-prefix --scan-limit 50 --pattern random --insecure-dev --no-header --label "${engine}-3n-scan-prefix-r${run}"
      ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload txn --txn-keys 3 --pattern random --insecure-dev --no-header --label "${engine}-3n-txn3-r${run}"
      sample_cluster_metrics 3 "${d}" "${bp}" "${engine}-3n-r${run}"
      stop_cluster
      rm -rf "${d}"
    done
    echo ""
  done

  echo "=== 3-node vs 5-node (LSM engine, mixed 50/50 & write) ==="
  for run in 1 2 3; do
    d5="${TMP_BASE}/5n-lsm-r${run}"
    mkdir -p "${d5}"
    bp="$(next_base_port)"
    start_cluster 5 lsm 50000 1048576 4 "${d5}" "${bp}"
    ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload write --pattern random --insecure-dev --label "lsm-5n-rand-write-r${run}"
    ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload mixed --read-ratio 0.5 --pattern random --insecure-dev --no-header --label "lsm-5n-mixed-r${run}"
    ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 3s --key-space 500 --value-size 128 --workload txn --txn-keys 3 --pattern random --insecure-dev --no-header --label "lsm-5n-txn3-r${run}"
    sample_cluster_metrics 5 "${d5}" "${bp}" "lsm-5n-r${run}"
    stop_cluster
    rm -rf "${d5}"
  done
} | tee "${OUT_WORKLOADS}"

{
  echo "# RaftKV 2.0 Compaction, Snapshot Under Load, & Recovery ($(date -u '+%Y-%m-%dT%H:%M:%SZ'))"
  echo "# Storage Mount: $(df -PT "${TMP_BASE}" | tail -n 1 | awk '{print $2, $1, $7}')"
  echo ""

  echo "=== 1. Compaction under concurrent writes (LSM 64 KiB memtable, trigger=2, 1 KB values) ==="
  dc="${TMP_BASE}/compact"
  mkdir -p "${dc}"
  bpc="$(next_base_port)"
  start_cluster 3 lsm 50000 65536 2 "${dc}" "${bpc}"
  ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 5s --key-space 200 --value-size 1024 --workload write --pattern random --insecure-dev --label "lsm-compact-under-load"
  sample_cluster_metrics 3 "${dc}" "${bpc}" "compact-under-load"
  stop_cluster
  rm -rf "${dc}"

  echo ""
  echo "=== 2. Snapshot generation under concurrent write load (threshold=500, 1 KB values) ==="
  for eng in memory lsm; do
    ds="${TMP_BASE}/snap-${eng}"
    mkdir -p "${ds}"
    bps="$(next_base_port)"
    start_cluster 3 "${eng}" 500 524288 4 "${ds}" "${bps}"
    ./bin/raftkv-bench --addrs "${CLUSTER_ADDRS}" --clients 12 --warmup 1s --duration 5s --key-space 300 --value-size 1024 --workload write --pattern random --insecure-dev --label "${eng}-snap-under-load"
    sample_cluster_metrics 3 "${ds}" "${bps}" "snap-under-load-${eng}"
    echo "--- Measuring cluster restart recovery time (${eng}) ---"
    stop_cluster
    t0_ns="$(date +%s%N)"
    start_cluster 3 "${eng}" 500 524288 4 "${ds}" "${bps}"
    t1_ns="$(date +%s%N)"
    rec_ms="$(( (t1_ns - t0_ns) / 1000000 ))"
    echo "RECOVERY_DURATION ${eng}_3node_ms=${rec_ms}"
    stop_cluster
    rm -rf "${ds}"
  done
} | tee "${OUT_OPS}"
