#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

info "Starting 3-node RaftKV cluster (workspace: ${DEMO_DIR})..."
rm -rf "${DEMO_DIR}"
mkdir -p "${DEMO_DIR}"

if [ ! -x "${ROOT_DIR}/bin/raftkv-server" ] || [ ! -x "${ROOT_DIR}/bin/raftkv" ]; then
  info "Building ./bin/raftkv-server and ./bin/raftkv..."
  (cd "${ROOT_DIR}" && make build >/dev/null)
fi

for i in 1 2 3; do
  start_single_node "${i}"
done

for i in 1 2 3; do
  if ! wait_node_ready "${i}"; then
    tail -n 30 "$(log_file "${i}")" || true
    fail "Node n${i} failed /readyz check within timeout"
  fi
done

pass "3-node RaftKV cluster started and all nodes report /readyz OK (n1, n2, n3)"
