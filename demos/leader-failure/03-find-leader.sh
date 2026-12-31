#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

LEADER_ID=""
for _ in $(seq 1 50); do
  LEADER_ID="$(query_leader_id "${ALL_ADDRS}")"
  if [ -n "${LEADER_ID}" ]; then
    break
  fi
  sleep 0.1
done
[ -n "${LEADER_ID}" ] || fail "Could not determine active leader from ${ALL_ADDRS}"

LEADER_NUM="${LEADER_ID#n}"
LEADER_PID="$(cat "$(pid_file "${LEADER_NUM}")" 2>/dev/null || true)"
[ -n "${LEADER_PID}" ] || fail "Missing PID file for leader ${LEADER_ID}"

{
  printf 'OLD_LEADER_ID=%q\n' "${LEADER_ID}"
  printf 'OLD_LEADER_NUM=%q\n' "${LEADER_NUM}"
} > "$(state_file)"

"${ROOT_DIR}/bin/raftkv" --addrs="${ALL_ADDRS}" --insecure-dev --json status
pass "Identified active Raft leader: ${LEADER_ID} (PID=${LEADER_PID})"
