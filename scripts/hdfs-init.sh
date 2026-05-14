#!/bin/bash
# =============================================================================
# HDFS Init: Creates warehouse and tmp directories for Hive after HDFS is ready
# NOTE: This container overrides the bde2020 entrypoint, so the automatic
#       env-var → XML config generation never runs. We write it manually.
# =============================================================================

set -e

MAX_RETRIES=30
RETRY_INTERVAL=10

echo "=========================================="
echo " HDFS Directory Initialization for Hive"
echo "=========================================="

# ── Generate minimal Hadoop config ──────────────────────────────────────────
# The bde2020 entrypoint normally converts CORE_CONF_* env vars into XML.
# Since we override entrypoint:, that step is skipped — write config directly.
export HADOOP_CONF_DIR=/tmp/hadoop-conf
mkdir -p "$HADOOP_CONF_DIR"

cat > "$HADOOP_CONF_DIR/core-site.xml" << 'EOF'
<?xml version="1.0"?>
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://namenode:9000</value>
  </property>
  <property>
    <name>dfs.permissions.enabled</name>
    <value>false</value>
  </property>
</configuration>
EOF

cat > "$HADOOP_CONF_DIR/hdfs-site.xml" << 'EOF'
<?xml version="1.0"?>
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>2</value>
  </property>
  <property>
    <name>dfs.permissions.enabled</name>
    <value>false</value>
  </property>
</configuration>
EOF

# ── Write log4j.properties to silence "not found" warnings ──────────────────
# HADOOP_CONF_DIR only has the two XMLs above; Hadoop also looks for
# log4j.properties here and warns repeatedly when it is absent.
cat > "$HADOOP_CONF_DIR/log4j.properties" << 'EOF'
log4j.rootLogger=WARN, console
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{yy/MM/dd HH:mm:ss} %p %c{2}: %m%n
EOF

echo "[INFO] Hadoop config written to $HADOOP_CONF_DIR"

# ── Wait for NameNode RPC port ───────────────────────────────────────────────
echo "[INFO] Waiting for NameNode RPC (namenode:9000)..."
for i in $(seq 1 $MAX_RETRIES); do
  if nc -z namenode 9000 2>/dev/null; then
    echo "[INFO] NameNode RPC is reachable."
    break
  fi

  echo "[INFO] Attempt $i/$MAX_RETRIES — NameNode RPC not up yet. Retrying in ${RETRY_INTERVAL}s..."
  sleep $RETRY_INTERVAL

  if [ "$i" -eq "$MAX_RETRIES" ]; then
    echo "[ERROR] NameNode RPC did not come up in time."
    exit 1
  fi
done

# ── Wait for NameNode to exit safe mode ─────────────────────────────────────
echo "[INFO] Waiting for NameNode to exit safe mode..."
for i in $(seq 1 $MAX_RETRIES); do
  SAFEMODE=$(hdfs dfsadmin -safemode get 2>/dev/null || echo "unavailable")

  if echo "$SAFEMODE" | grep -q "Safe mode is OFF"; then
    echo "[INFO] NameNode is ready (safe mode is OFF)."
    break
  fi

  echo "[INFO] Attempt $i/$MAX_RETRIES — ${SAFEMODE:-unavailable}. Retrying in ${RETRY_INTERVAL}s..."
  sleep $RETRY_INTERVAL

  if [ "$i" -eq "$MAX_RETRIES" ]; then
    echo "[ERROR] NameNode did not exit safe mode in time."
    exit 1
  fi
done

# ── Create HDFS directories ──────────────────────────────────────────────────
echo "[INFO] Creating required HDFS directories..."

hdfs dfs -mkdir -p /user/hive/warehouse
hdfs dfs -mkdir -p /tmp/hive
hdfs dfs -mkdir -p /user/root

hdfs dfs -chmod 1777 /tmp
hdfs dfs -chmod 1777 /tmp/hive
hdfs dfs -chmod g+w   /user/hive/warehouse
hdfs dfs -chown root  /user/root

echo "[INFO] HDFS directories initialized successfully:"
hdfs dfs -ls /user/hive/
hdfs dfs -ls /tmp/

echo "[INFO] HDFS initialization complete."