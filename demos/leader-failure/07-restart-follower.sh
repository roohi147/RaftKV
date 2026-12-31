#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

[ -f "$(state_file)" ] || fail "Missing $(state_file); run 05-verify-election.sh first"
# shellcheck source=/dev/null
source "$(state_file)"

info "Restarting previously terminated node ${OLD_LEADER_ID} using preserved data dir ${DEMO_DIR}/${OLD_LEADER_ID}..."
start_single_node "${OLD_LEADER_NUM}"

if ! wait_node_ready "${OLD_LEADER_NUM}"; then
  tail -n 30 "$(log_file "${OLD_LEADER_NUM}")" || true
  fail "Restarted node ${OLD_LEADER_ID} did not pass /readyz within 10s"
fi

pass "Node ${OLD_LEADER_ID} restarted cleanly and passed /readyz"
