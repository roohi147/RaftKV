#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="${1:-deploy/compose/docker-compose.3node.yml}"
NETWORK="${DOCKER_NETWORK:-compose_raftkv-net}"
DURATION="${CHAOS_DURATION:-30}"
NODES=(raftkv-n1 raftkv-n2 raftkv-n3)

echo "Starting background benchmark while injecting Docker chaos (${DURATION}s)..."
./bin/raftkv-bench \
  --addrs="127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003" \
  --clients=8 \
  --warmup=2s \
  --duration="${DURATION}s" \
  --read-ratio=0.5 \
  --insecure-dev \
  --label="docker-chaos" &
BENCH_PID=$!

END_AT=$((SECONDS + DURATION))
while [ "${SECONDS}" -lt "${END_AT}" ]; do
  IDX=$((RANDOM % ${#NODES[@]}))
  TARGET="${NODES[$IDX]}"
  ACTION=$((RANDOM % 2))
  if [ "${ACTION}" -eq 0 ]; then
    echo "[CHAOS] Killing ${TARGET}..."
    docker kill "${TARGET}" >/dev/null 2>&1 || true
    sleep 3
    echo "[CHAOS] Starting ${TARGET}..."
    docker start "${TARGET}" >/dev/null 2>&1 || true
  else
    echo "[CHAOS] Disconnecting ${TARGET} from ${NETWORK}..."
    docker network disconnect "${NETWORK}" "${TARGET}" >/dev/null 2>&1 || true
    sleep 3
    echo "[CHAOS] Reconnecting ${TARGET} to ${NETWORK}..."
    docker network connect "${NETWORK}" "${TARGET}" >/dev/null 2>&1 || true
  fi
  sleep 4
done

wait "${BENCH_PID}"
echo "Chaos run complete (${COMPOSE_FILE}). All nodes restored."
