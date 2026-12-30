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

if kill -0 "${LEADER_PID}" 2>/dev/null; then
  fail "Leader ${OLD_LEADER_ID} (PID=${LEADER_PID}) is still running after SIGKILL"
fi

pass "Leader ${OLD_LEADER_ID} terminated via SIGKILL"
