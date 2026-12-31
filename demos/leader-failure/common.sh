#!/usr/bin/env bash
set -euo pipefail

DEMO_DIR="${DEMO_DIR:-/tmp/raftkv-leader-demo}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

PEERS="n1=127.0.0.1:17301,n2=127.0.0.1:17302,n3=127.0.0.1:17303"
CLIENT_PEERS="n1=127.0.0.1:18301,n2=127.0.0.1:18302,n3=127.0.0.1:18303"
ALL_ADDRS="127.0.0.1:18301,127.0.0.1:18302,127.0.0.1:18303"
NUM_KEYS="${NUM_KEYS:-100}"

pass() { printf "\033[1;32m[PASS]\033[0m %s\n" "$*"; }
fail() { printf "\033[1;31m[FAIL]\033[0m %s\n" "$*" >&2; exit 1; }
info() { printf "\033[1;34m[INFO]\033[0m %s\n" "$*"; }

raft_port()   { echo "1730$1"; }
client_port() { echo "1830$1"; }
admin_port()  { echo "1930$1"; }

pid_file() { echo "${DEMO_DIR}/n$1.pid"; }
log_file() { echo "${DEMO_DIR}/n$1.log"; }
state_file() { echo "${DEMO_DIR}/demo.state"; }

start_single_node() {
  local idx="$1"
  mkdir -p "${DEMO_DIR}/n${idx}"
  "${ROOT_DIR}/bin/raftkv-server" \
    --node-id="n${idx}" \
    --raft-addr="127.0.0.1:$(raft_port "${idx}")" \
    --client-addr="127.0.0.1:$(client_port "${idx}")" \
    --admin-addr="127.0.0.1:$(admin_port "${idx}")" \
    --peers="${PEERS}" \
    --client-peers="${CLIENT_PEERS}" \
    --data-dir="${DEMO_DIR}/n${idx}" \
    --bootstrap \
    --storage-engine=lsm \
    --fsync=always \
    --snapshot-threshold=500 \
    --insecure-dev \
    --log-level=warn \
    >"$(log_file "${idx}")" 2>&1 &
  echo "$!" > "$(pid_file "${idx}")"
}

wait_node_ready() {
  local idx="$1"
  local url="http://127.0.0.1:$(admin_port "${idx}")/readyz"
  for _ in $(seq 1 100); do
    if curl -fsS "${url}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

query_leader_id() {
  local addrs="$1"
  local status_json
  status_json="$("${ROOT_DIR}/bin/raftkv" --addrs="${addrs}" --insecure-dev --json status 2>/dev/null || true)"
  printf '%s' "${status_json}" | sed -n 's/.*"leader_id": "\([^"]*\)".*/\1/p'
}

query_applied_index() {
  local addr="$1"
  local status_json
  status_json="$("${ROOT_DIR}/bin/raftkv" --addrs="${addr}" --insecure-dev --json status 2>/dev/null || true)"
  printf '%s' "${status_json}" | sed -n 's/.*"applied_index": \([0-9]*\).*/\1/p'
}
