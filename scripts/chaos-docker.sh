#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="${1:-deploy/compose/docker-compose.3node.yml}"
DURATION="${CHAOS_DURATION:-30}"

if [[ "${COMPOSE_FILE}" == *"5node"* ]]; then
  NODES=(raftkv-n1 raftkv-n2 raftkv-n3 raftkv-n4 raftkv-n5)
  ADDRS="127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003,127.0.0.1:8004,127.0.0.1:8005"
else
  NODES=(raftkv-n1 raftkv-n2 raftkv-n3)
  ADDRS="127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003"
fi

if [ -n "${DOCKER_NETWORK:-}" ]; then
  NETWORK="${DOCKER_NETWORK}"
else
  NETWORK="$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' raftkv-n1 2>/dev/null || echo 'compose_raftkv-net')"
fi

if [ ! -x ./bin/raftkv-bench ]; then
  make build >/dev/null
fi

echo "Starting background benchmark while injecting Docker chaos (${DURATION}s, network=${NETWORK})..."
./bin/raftkv-bench \
  --addrs="${ADDRS}" \
  --clients=8 \
  --warmup=2s \
  --duration="${DURATION}s" \
  --read-ratio=0.5 \
  --insecure-dev \
  --label="docker-chaos" &
BENCH_PID=$!

sleep 2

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
