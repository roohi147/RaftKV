#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

[ -f "$(state_file)" ] || fail "Missing $(state_file); run 03-find-leader.sh first"
# shellcheck source=/dev/null
source "$(state_file)"

SURVIVOR_ADDRS=""
for i in 1 2 3; do
  if [ "${i}" != "${OLD_LEADER_NUM}" ]; then
    [ -n "${SURVIVOR_ADDRS}" ] && SURVIVOR_ADDRS="${SURVIVOR_ADDRS},"
    SURVIVOR_ADDRS="${SURVIVOR_ADDRS}127.0.0.1:$(client_port "${i}")"
  fi
done

NEW_LEADER_ID=""
for _ in $(seq 1 80); do
  CANDIDATE="$(query_leader_id "${SURVIVOR_ADDRS}")"
  if [ -n "${CANDIDATE}" ] && [ "${CANDIDATE}" != "${OLD_LEADER_ID}" ]; then
    NEW_LEADER_ID="${CANDIDATE}"
    break
  fi
  sleep 0.1
done
[ -n "${NEW_LEADER_ID}" ] || fail "Surviving nodes (${SURVIVOR_ADDRS}) failed to elect a new leader within 8s"

{
  printf 'OLD_LEADER_ID=%q\n' "${OLD_LEADER_ID}"
  printf 'OLD_LEADER_NUM=%q\n' "${OLD_LEADER_NUM}"
  printf 'NEW_LEADER_ID=%q\n' "${NEW_LEADER_ID}"
  printf 'SURVIVOR_ADDRS=%q\n' "${SURVIVOR_ADDRS}"
} > "$(state_file)"

"${ROOT_DIR}/bin/raftkv" --addrs="${SURVIVOR_ADDRS}" --insecure-dev --json status
pass "Failover verified: new leader ${NEW_LEADER_ID} elected (previous leader ${OLD_LEADER_ID} down)"
