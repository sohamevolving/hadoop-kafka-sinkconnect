#!/bin/bash
# =============================================================================
# Namenode Entrypoint: Formats HDFS on first run, then starts namenode
# =============================================================================

set -e

NAMENODE_DIR="/hadoop/dfs/name"

echo "=========================================="
echo " Hadoop NameNode Initialization"
echo "=========================================="

# Format HDFS only if not already formatted
if [ ! -d "${NAMENODE_DIR}/current" ]; then
  echo "[INFO] First run detected — formatting HDFS NameNode..."
  hdfs namenode -format -force -nonInteractive
  echo "[INFO] HDFS formatted successfully."
else
  echo "[INFO] HDFS already formatted. Skipping format step."
fi

# Start namenode
echo "[INFO] Starting NameNode..."
exec hdfs namenode