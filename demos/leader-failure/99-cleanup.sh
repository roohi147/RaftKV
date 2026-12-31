#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

for i in 1 2 3; do
  pf="$(pid_file "${i}")"
  if [ -f "${pf}" ]; then
    pid="$(cat "${pf}" 2>/dev/null || true)"
    if [ -n "${pid}" ] && kill -0 "${pid}" 2>/dev/null; then
      kill -TERM "${pid}" >/dev/null 2>&1 || true
      for _ in $(seq 1 20); do
        if ! kill -0 "${pid}" 2>/dev/null; then
          break
        fi
        sleep 0.1
      done
      if kill -0 "${pid}" 2>/dev/null; then
        kill -KILL "${pid}" >/dev/null 2>&1 || true
      fi
    fi
  fi
done

rm -rf "${DEMO_DIR}"
pass "Cleaned up demo processes and temporary workspace (${DEMO_DIR})"
