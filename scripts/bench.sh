#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

if [ ! -x bin/raftkv-server ] || [ ! -x bin/raftkv-bench ]; then
  make build >/dev/null
fi

ADDRS="${1:-127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003}"
CLIENTS="${CLIENTS:-16}"
DURATION="${DURATION:-5s}"
WARMUP="${WARMUP:-1s}"
READ_RATIO="${READ_RATIO:-0.5}"
VALUE_SIZE="${VALUE_SIZE:-128}"
LABEL="${LABEL:-raftkv-bench}"

exec ./bin/raftkv-bench \
  --addrs "${ADDRS}" \
  --clients "${CLIENTS}" \
  --duration "${DURATION}" \
  --warmup "${WARMUP}" \
  --read-ratio "${READ_RATIO}" \
  --value-size "${VALUE_SIZE}" \
  --label "${LABEL}" \
  --insecure-dev
