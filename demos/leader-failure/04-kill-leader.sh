#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

[ -f "$(state_file)" ] || fail "Missing $(state_file); run 03-find-leader.sh first"
# shellcheck source=/dev/null
source "$(state_file)"

LEADER_PID="$(cat "$(pid_file "${OLD_LEADER_NUM}")" 2>/dev/null || true)"
[ -n "${LEADER_PID}" ] || fail "No running PID recorded for leader ${OLD_LEADER_ID}"

info "Terminating leader ${OLD_LEADER_ID} (PID=${LEADER_PID}) abruptly with SIGKILL..."
kill -KILL "${LEADER_PID}"
wait "${LEADER_PID}" 2>/dev/null || true
rm -f "$(pid_file "${OLD_LEADER_NUM}")"

for _ in $(seq 1 30); do
  if ! kill -0 "${LEADER_PID}" 2>/dev/null; then
    break
  fi
  sleep 0.1
done

if kill -0 "${LEADER_PID}" 2>/dev/null; then
  proc_state="$(awk '{print $3}' "/proc/${LEADER_PID}/stat" 2>/dev/null || true)"
  if [ "${proc_state}" != "Z" ]; then
    fail "Leader ${OLD_LEADER_ID} (PID=${LEADER_PID}) is still running after SIGKILL (state=${proc_state:-unknown})"
  fi
fi

pass "Leader ${OLD_LEADER_ID} terminated via SIGKILL"
