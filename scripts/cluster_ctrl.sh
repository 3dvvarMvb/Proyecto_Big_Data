#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

CMD="${1:-help}"
WORKERS="${2:-4}"

wait_minio() {
  echo "[cluster_ctrl] Waiting for MinIO health..."
  for i in $(seq 1 30); do
    if curl -sf http://localhost:19000/minio/health/live >/dev/null 2>&1; then
      echo "[cluster_ctrl] MinIO is healthy."
      return 0
    fi
    sleep 1
  done
  echo "[cluster_ctrl] ERROR: MinIO did not become healthy in time." >&2
  return 1
}

wait_spark_workers() {
  local target="$1"
  echo "[cluster_ctrl] Waiting for ${target} Spark worker(s) to register..."
  for i in $(seq 1 45); do
    local alive
    alive=$(curl -sf http://localhost:18080/json/ 2>/dev/null | python3 -c "import sys,json; d=json.load(sys.stdin); print(sum(1 for w in d.get('workers',[]) if w.get('state')=='ALIVE'))" 2>/dev/null || echo 0)
    if [[ "$alive" -eq "$target" ]]; then
      echo "[cluster_ctrl] Spark cluster ready: ${alive}/${target} ALIVE workers."
      return 0
    fi
    sleep 1
  done
  echo "[cluster_ctrl] ERROR: Expected ${target} Spark workers, got ${alive:-0}." >&2
  return 1
}

wait_dask_workers() {
  local target="$1"
  echo "[cluster_ctrl] Waiting for ${target} Dask worker(s) to register..."
  for i in $(seq 1 45); do
    local alive
    alive=$(docker exec fwi-dask-client python3 -c "from distributed import Client; c=Client('tcp://dask-scheduler:8786', timeout='5s'); n=len(c.scheduler_info()['workers']); c.close(); print(n)" 2>/dev/null || echo 0)
    if [[ "$alive" -eq "$target" ]]; then
      echo "[cluster_ctrl] Dask cluster ready: ${alive}/${target} workers."
      return 0
    fi
    sleep 1
  done
  echo "[cluster_ctrl] ERROR: Expected ${target} Dask workers, got ${alive:-0}." >&2
  return 1
}

case "$CMD" in
  build)
    echo "[cluster_ctrl] Building Spark and Dask images..."
    docker compose --profile spark build spark-master
    docker compose --profile dask build dask-scheduler
    ;;
  spark)
    echo "[cluster_ctrl] Stopping Dask profile (if active) to preserve host RAM..."
    docker compose --profile dask stop dask-worker dask-scheduler dask-client 2>/dev/null || true
    docker compose --profile dask rm -f dask-worker dask-scheduler dask-client 2>/dev/null || true
    echo "[cluster_ctrl] Starting Spark profile with N=${WORKERS} worker(s) (1 vCPU, 1 GiB RAM each)..."
    docker compose --profile spark up -d --scale spark-worker="$WORKERS" --remove-orphans
    wait_minio
    wait_spark_workers "$WORKERS"
    ;;
  dask)
    echo "[cluster_ctrl] Stopping Spark profile (if active) to preserve host RAM..."
    docker compose --profile spark stop spark-worker spark-master spark-driver 2>/dev/null || true
    docker compose --profile spark rm -f spark-worker spark-master spark-driver 2>/dev/null || true
    echo "[cluster_ctrl] Starting Dask profile with N=${WORKERS} worker(s) (1 vCPU, 1 GiB RAM each)..."
    docker compose --profile dask up -d --scale dask-worker="$WORKERS" --remove-orphans
    wait_minio
    wait_dask_workers "$WORKERS"
    ;;
  down)
    echo "[cluster_ctrl] Stopping all cluster containers (preserving MinIO volume & images)..."
    docker compose --profile spark --profile dask --profile core down
    ;;
  status)
    docker compose --profile spark --profile dask ps
    echo "--- Host Memory ---"
    free -h
    ;;
  *)
    echo "Usage: $0 {build|spark <N>|dask <N>|down|status}"
    exit 1
    ;;
esac
