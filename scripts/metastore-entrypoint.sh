#!/bin/bash
# =============================================================================
# Hive Metastore Entrypoint: Initializes schema and starts the metastore
# =============================================================================

set -e

POSTGRES_HOST="hive-metastore-postgresql"
POSTGRES_PORT=5432
MAX_RETRIES=30
RETRY_INTERVAL=5

echo "=========================================="
echo " Hive Metastore Initialization"
echo "=========================================="

# Wait for PostgreSQL port to be reachable
# NOTE: pg_isready is not available in the bde2020/hive image; use nc instead.
# NOTE: By the time this container starts, namenode health and hdfs-init
#       completion are already guaranteed by depends_on in docker-compose.yml —
#       no need to re-check HDFS safe mode here.
echo "[INFO] Waiting for PostgreSQL to be ready..."
for i in $(seq 1 $MAX_RETRIES); do
  if nc -z "$POSTGRES_HOST" "$POSTGRES_PORT" 2>/dev/null; then
    echo "[INFO] PostgreSQL is ready."
    break
  fi
  echo "[INFO] Attempt $i/$MAX_RETRIES — PostgreSQL not ready yet. Retrying in ${RETRY_INTERVAL}s..."
  sleep $RETRY_INTERVAL

  if [ "$i" -eq "$MAX_RETRIES" ]; then
    echo "[ERROR] PostgreSQL did not become ready within the timeout period."
    exit 1
  fi
done

# Initialize or upgrade Hive schema
echo "[INFO] Checking Hive metastore schema..."
if schematool -dbType postgres -info 2>&1 | grep -q "Hive distribution version"; then
  echo "[INFO] Hive schema already exists."
else
  echo "[INFO] Initializing Hive metastore schema..."
  schematool -dbType postgres -initSchema
  echo "[INFO] Hive schema initialized successfully."
fi

# Start the Hive Metastore service
echo "[INFO] Starting Hive Metastore service..."
exec hive --service metastore