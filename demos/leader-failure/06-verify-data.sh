#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

[ -f "$(state_file)" ] || fail "Missing $(state_file); run 05-verify-election.sh first"
# shellcheck source=/dev/null
source "$(state_file)"

info "Reading ${NUM_KEYS} committed keys via surviving quorum (${SURVIVOR_ADDRS})..."
for i in $(seq 1 "${NUM_KEYS}"); do
  key="$(printf 'demo-failover-%03d' "${i}")"
  expected="$(printf 'value-%03d-committed' "${i}")"
  got="$("${ROOT_DIR}/bin/raftkv" --addrs="${SURVIVOR_ADDRS}" --insecure-dev get "${key}" 2>/dev/null || true)"
  if [ "${got}" != "${expected}" ]; then
    fail "Read verification mismatch on ${key}: got=${got:-<empty>} want=${expected}"
  fi
done

pass "Verified all ${NUM_KEYS} committed keys intact via surviving quorum (${NEW_LEADER_ID})"
