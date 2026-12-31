#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

BLUE='\033[1;34m'
GREEN='\033[1;32m'
YELLOW='\033[1;33m'
RED='\033[1;31m'
NC='\033[0m'

log()  { printf "${BLUE}[DEMO]${NC} %s\n" "$*"; }
ok()   { printf "${GREEN}[ OK ]${NC} %s\n" "$*"; }
warn() { printf "${YELLOW}[WARN]${NC} %s\n" "$*"; }

WORK_DIR="$(mktemp -d)"
PEERS="n1=127.0.0.1:17201,n2=127.0.0.1:17202,n3=127.0.0.1:17203"
CLIENT_PEERS="n1=127.0.0.1:18201,n2=127.0.0.1:18202,n3=127.0.0.1:18203"
ADDRS="127.0.0.1:18201,127.0.0.1:18202,127.0.0.1:18203"

PIDS=("" "" "" "")
cleanup() {
  for i in 1 2 3; do
    if [ -n "${PIDS[$i]:-}" ]; then
      kill -TERM "${PIDS[$i]}" >/dev/null 2>&1 || true
    fi
  done
  wait >/dev/null 2>&1 || true
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

start_node() {
  local i="$1"
  mkdir -p "${WORK_DIR}/n${i}"
  ./bin/raftkv-server \
    --node-id="n${i}" \
    --raft-addr="127.0.0.1:1720${i}" \
    --client-addr="127.0.0.1:1820${i}" \
    --admin-addr="127.0.0.1:1920${i}" \
    --peers="${PEERS}" \
    --client-peers="${CLIENT_PEERS}" \
    --data-dir="${WORK_DIR}/n${i}" \
    --bootstrap \
    --fsync=always \
    --snapshot-threshold=500 \
    --insecure-dev \
    --log-level=warn \
    >"${WORK_DIR}/n${i}.log" 2>&1 &
  PIDS[$i]=$!
}

log "1/7 Building RaftKV binaries..."
make build >/dev/null
ok "Binaries ready in ./bin/"

log "2/7 Starting 3-node RaftKV cluster (n1, n2, n3)..."
for i in 1 2 3; do
  start_node "${i}"
done

READY=0
for _ in $(seq 1 60); do
  if curl -fsS http://127.0.0.1:19201/readyz >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.1
done
if [ "${READY}" -ne 1 ]; then
  printf "${RED}[FAIL]${NC} Initial cluster failed readiness check!\n"
  curl -sS http://127.0.0.1:19201/readyz || true
  echo ""
  tail -n 20 "${WORK_DIR}/n1.log" || true
  exit 1
fi

STATUS_JSON="$(./bin/raftkv --addrs="${ADDRS}" --insecure-dev --json status)"
LEADER_ID="$(printf '%s' "${STATUS_JSON}" | sed -n 's/.*"leader_id": "\([^"]*\)".*/\1/p')"
if [ -z "${LEADER_ID}" ]; then
  printf "${RED}[FAIL]${NC} Initial cluster elected no leader! status=%s\n" "${STATUS_JSON}"
  exit 1
fi
ok "Cluster ready! Initial leader is ${LEADER_ID}"
printf '%s\n' "${STATUS_JSON}"

log "3/7 Running optional preload benchmark and writing 1,000 deterministic keys..."
# Optional throughput warmup via raftkv-bench: never hide its exit code silently;
# report optional benchmark status separately from the mandatory 1,000-key recovery demo.
PRELOAD_STATUS="PASS"
if ./bin/raftkv-bench \
  --addrs="${ADDRS}" \
  --clients=8 \
  --warmup=0s \
  --duration=1s \
  --read-ratio=0.0 \
  --key-space=1000 \
  --value-size=64 \
  --insecure-dev \
  --label="demo-preload" >"${WORK_DIR}/preload-bench.log" 2>&1; then
  ok "Optional preload benchmark passed (see ${WORK_DIR}/preload-bench.log in run)."
else
  bench_rc=$?
  PRELOAD_STATUS="WARN (exit=${bench_rc})"
  warn "Optional preload benchmark failed with exit=${bench_rc} (non-fatal; core recovery demonstration continues):"
  tail -n 10 "${WORK_DIR}/preload-bench.log" || true
fi

for i in $(seq 1 1000); do
  if (( i % 250 == 0 )); then
    printf "    wrote %d / 1000 deterministic demo keys...\n" "${i}"
  fi
  ./bin/raftkv --addrs="${ADDRS}" --insecure-dev put "demo-k-${i}" "demo-v-${i}" >/dev/null
done
ok "All 1,000 deterministic keys (demo-k-1..demo-k-1000) committed and applied!"

LEADER_NUM="${LEADER_ID#n}"
log "4/7 Killing current leader ${LEADER_ID} (PID ${PIDS[$LEADER_NUM]}) with SIGKILL..."
kill -KILL "${PIDS[$LEADER_NUM]}"
wait "${PIDS[$LEADER_NUM]}" 2>/dev/null || true
PIDS[$LEADER_NUM]=""
warn "Node ${LEADER_ID} terminated abruptly!"

log "5/7 Waiting for remaining nodes to elect a new leader..."
SURVIVORS=""
for i in 1 2 3; do
  if [ "$i" != "$LEADER_NUM" ]; then
    if [ -n "${SURVIVORS}" ]; then SURVIVORS="${SURVIVORS},"; fi
    SURVIVORS="${SURVIVORS}127.0.0.1:1820${i}"
  fi
done

NEW_LEADER=""
for _ in $(seq 1 60); do
  NEW_STATUS="$(./bin/raftkv --addrs="${SURVIVORS}" --insecure-dev --json status 2>/dev/null || true)"
  CANDIDATE="$(printf '%s' "${NEW_STATUS}" | sed -n 's/.*"leader_id": "\([^"]*\)".*/\1/p')"
  if [ -n "${CANDIDATE}" ] && [ "${CANDIDATE}" != "${LEADER_ID}" ]; then
    NEW_LEADER="${CANDIDATE}"
    break
  fi
  sleep 0.1
done
if [ -z "${NEW_LEADER}" ]; then
  printf "${RED}[FAIL]${NC} No new leader elected!\n"
  exit 1
fi
ok "Failover complete! New leader elected: ${NEW_LEADER}"

log "6/7 Reading all 1,000 keys back linearly via surviving quorum..."
for i in $(seq 1 1000); do
  GOT="$(./bin/raftkv --addrs="${SURVIVORS}" --insecure-dev get "demo-k-${i}")"
  EXPECTED="demo-v-${i}"
  if [ "${GOT}" != "${EXPECTED}" ]; then
    printf "${RED}[FAIL]${NC} Key demo-k-${i} mismatch: got=%q expected=%q\n" "${GOT}" "${EXPECTED}"
    exit 1
  fi
  if (( i % 250 == 0 )); then
    printf "    verified %d / 1000 keys...\n" "${i}"
  fi
done
ok "All 1,000 keys verified intact after leader crash!"

log "7/7 Restarting old crashed node ${LEADER_ID} and verifying log/snapshot catch-up..."
start_node "${LEADER_NUM}"
REJOIN_READY=0
for _ in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:1920${LEADER_NUM}/readyz" >/dev/null 2>&1; then
    REJOIN_READY=1
    break
  fi
  sleep 0.1
done
if [ "${REJOIN_READY}" -ne 1 ]; then
  printf "${RED}[FAIL]${NC} Restarted node ${LEADER_ID} failed readiness check!\n"
  curl -sS "http://127.0.0.1:1920${LEADER_NUM}/readyz" || true
  echo ""
  tail -n 30 "${WORK_DIR}/n${LEADER_NUM}.log" || true
  exit 1
fi

LEADER_APPLIED="$(./bin/raftkv --addrs="127.0.0.1:1820${NEW_LEADER#n}" --insecure-dev --json status | sed -n 's/.*"applied_index": \([0-9]*\).*/\1/p')"
REJOINED_APPLIED="0"
CAUGHT_UP=0
for _ in $(seq 1 60); do
  REJOINED_JSON="$(./bin/raftkv --addrs="127.0.0.1:1820${LEADER_NUM}" --insecure-dev --json status 2>/dev/null || true)"
  REJOINED_APPLIED="$(printf '%s' "${REJOINED_JSON}" | sed -n 's/.*"applied_index": \([0-9]*\).*/\1/p')"
  if [ -n "${REJOINED_APPLIED}" ] && [ "${REJOINED_APPLIED}" -ge "${LEADER_APPLIED}" ]; then
    CAUGHT_UP=1
    break
  fi
  sleep 0.1
done
if [ "${CAUGHT_UP}" -ne 1 ]; then
  printf "${RED}[FAIL]${NC} Node ${LEADER_ID} did not catch up (applied_index=${REJOINED_APPLIED:-0}, leader_applied=${LEADER_APPLIED})!\n"
  exit 1
fi
ok "Node ${LEADER_ID} rejoined and caught up (applied_index=${REJOINED_APPLIED}, leader_applied=${LEADER_APPLIED})!"
echo ""
printf "${GREEN}[PASS]${NC} Core failure-and-recovery demo passed (0 data loss, automatic failover, rejoin verified) | Optional preload benchmark: %s\n" "${PRELOAD_STATUS}"
