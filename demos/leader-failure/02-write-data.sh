#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

info "Writing ${NUM_KEYS} deterministic keys to the cluster..."
for i in $(seq 1 "${NUM_KEYS}"); do
  key="$(printf 'demo-failover-%03d' "${i}")"
  val="$(printf 'value-%03d-committed' "${i}")"
  if ! "${ROOT_DIR}/bin/raftkv" --addrs="${ALL_ADDRS}" --insecure-dev put "${key}" "${val}" >/dev/null; then
    fail "Failed writing deterministic key ${key}"
  fi
done

pass "Successfully wrote and committed ${NUM_KEYS} deterministic keys (demo-failover-001..$(printf '%03d' "${NUM_KEYS}"))"
