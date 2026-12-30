#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

[ -f "$(state_file)" ] || fail "Missing $(state_file); run 05-verify-election.sh first"
# shellcheck source=/dev/null
source "$(state_file)"

# Write a post-failover key after crash so the rejoined node must catch up across terms.
post_key="demo-post-failover-key"
post_val="replicated-under-${NEW_LEADER_ID}"
"${ROOT_DIR}/bin/raftkv" --addrs="${SURVIVOR_ADDRS}" --insecure-dev put "${post_key}" "${post_val}" >/dev/null \
  || fail "Failed writing post-failover key ${post_key}"

NEW_LEADER_NUM="${NEW_LEADER_ID#n}"
LEADER_ADDR="127.0.0.1:$(client_port "${NEW_LEADER_NUM}")"
REJOINED_ADDR="127.0.0.1:$(client_port "${OLD_LEADER_NUM}")"

LEADER_APPLIED="$(query_applied_index "${LEADER_ADDR}")"
[ -n "${LEADER_APPLIED}" ] || fail "Unable to read leader applied_index from ${LEADER_ADDR}"

REJOINED_APPLIED="0"
CAUGHT_UP=0
for _ in $(seq 1 80); do
  REJOINED_APPLIED="$(query_applied_index "${REJOINED_ADDR}")"
  if [ -n "${REJOINED_APPLIED}" ] && [ "${REJOINED_APPLIED}" -ge "${LEADER_APPLIED}" ]; then
    CAUGHT_UP=1
    break
  fi
  sleep 0.1
done
[ "${CAUGHT_UP}" -eq 1 ] || fail "Node ${OLD_LEADER_ID} lagged behind (rejoined=${REJOINED_APPLIED:-0}, leader=${LEADER_APPLIED})"

got_post="$("${ROOT_DIR}/bin/raftkv" --addrs="${ALL_ADDRS}" --insecure-dev get "${post_key}" 2>/dev/null || true)"
[ "${got_post}" = "${post_val}" ] || fail "Post-failover key verification failed: got=${got_post:-<empty>} want=${post_val}"

pass "Follower ${OLD_LEADER_ID} rejoined as healthy follower and caught up (applied_index=${REJOINED_APPLIED} >= leader_applied=${LEADER_APPLIED}); post-failover key verified"
