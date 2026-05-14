#!/bin/bash
# =============================================================================
# HiveServer2 Entrypoint: Waits for metastore, then starts HiveServer2
# =============================================================================

set -e

METASTORE_HOST="hive-metastore"
METASTORE_PORT=9083
MAX_RETRIES=40
RETRY_INTERVAL=10

echo "=========================================="
echo " HiveServer2 Initialization"
echo "=========================================="

# Wait for Hive Metastore thrift service
echo "[INFO] Waiting for Hive Metastore at ${METASTORE_HOST}:${METASTORE_PORT}..."
for i in $(seq 1 $MAX_RETRIES); do
  if nc -z "$METASTORE_HOST" "$METASTORE_PORT" 2>/dev/null; then
    echo "[INFO] Hive Metastore is ready."
    break
  fi
  echo "[INFO] Attempt $i/$MAX_RETRIES — Metastore not ready. Retrying in ${RETRY_INTERVAL}s..."
  sleep $RETRY_INTERVAL

  if [ "$i" -eq "$MAX_RETRIES" ]; then
    echo "[ERROR] Hive Metastore did not become available within the timeout period."
    exit 1
  fi
done

echo "[INFO] Starting HiveServer2..."
exec hive --service hiveserver2