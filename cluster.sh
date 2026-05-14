#!/bin/bash
# =============================================================================
#  cluster.sh — Management script for Hadoop + Hive Docker cluster
#  Usage: ./cluster.sh [start|stop|restart|status|logs|test|clean]
# =============================================================================

set -e

COMPOSE_FILE="docker-compose.yml"
CLUSTER_NAME="Hadoop + Hive Cluster"

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

log()    { echo -e "${CYAN}[INFO]${NC}  $*"; }
ok()     { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()   { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()  { echo -e "${RED}[ERROR]${NC} $*"; }
header() { echo -e "\n${CYAN}========================================${NC}"; \
           echo -e "${CYAN} $*${NC}"; \
           echo -e "${CYAN}========================================${NC}"; }

# ---- MAKE SCRIPTS EXECUTABLE ------------------------------------------------
chmod +x scripts/*.sh 2>/dev/null || true

# ---- COMMANDS ---------------------------------------------------------------

cmd_start() {
  header "Starting $CLUSTER_NAME"
  log "Pulling latest images..."
  docker compose -f "$COMPOSE_FILE" pull --quiet

  log "Starting services (this may take a few minutes on first run)..."
  docker compose -f "$COMPOSE_FILE" up -d --remove-orphans

  log "Waiting for all health checks to pass..."
  cmd_status
}

cmd_stop() {
  header "Stopping $CLUSTER_NAME"
  docker compose -f "$COMPOSE_FILE" down
  ok "All services stopped."
}

cmd_restart() {
  cmd_stop
  cmd_start
}

cmd_status() {
  header "Cluster Status"

  SERVICES=("namenode" "datanode1" "datanode2" "hive-metastore-postgresql" "hive-metastore" "hiveserver2")

  echo ""
  printf "%-35s %-12s %-10s\n" "SERVICE" "STATUS" "HEALTH"
  printf "%-35s %-12s %-10s\n" "-------" "------" "------"

  all_healthy=true
  for svc in "${SERVICES[@]}"; do
    STATUS=$(docker inspect --format='{{.State.Status}}' "$svc" 2>/dev/null || echo "not found")
    HEALTH=$(docker inspect --format='{{if .State.Health}}{{.State.Health.Status}}{{else}}N/A{{end}}' "$svc" 2>/dev/null || echo "N/A")

    if [ "$STATUS" = "running" ] && { [ "$HEALTH" = "healthy" ] || [ "$HEALTH" = "N/A" ]; }; then
      printf "${GREEN}%-35s %-12s %-10s${NC}\n" "$svc" "$STATUS" "$HEALTH"
    elif [ "$STATUS" = "running" ] && [ "$HEALTH" = "starting" ]; then
      printf "${YELLOW}%-35s %-12s %-10s${NC}\n" "$svc" "$STATUS" "$HEALTH"
      all_healthy=false
    else
      printf "${RED}%-35s %-12s %-10s${NC}\n" "$svc" "$STATUS" "$HEALTH"
      all_healthy=false
    fi
  done

  echo ""
  if $all_healthy; then
    ok "All services are healthy!"
  else
    warn "Some services are not yet healthy. Run './cluster.sh logs <service>' for details."
  fi

  echo ""
  header "Web UIs"
  echo "  NameNode Web UI     → http://localhost:9870"
  echo "  DataNode 1 Web UI   → http://localhost:9864"
  echo "  DataNode 2 Web UI   → http://localhost:9865"
  echo "  HiveServer2 Web UI  → http://localhost:10002"
  echo ""
  echo "  HDFS RPC            → hdfs://localhost:9000"
  echo "  Hive JDBC           → jdbc:hive2://localhost:10000"
  echo "  Metastore Thrift    → thrift://localhost:9083"
}

cmd_logs() {
  SERVICE="${2:-}"
  if [ -n "$SERVICE" ]; then
    docker compose -f "$COMPOSE_FILE" logs -f --tail=100 "$SERVICE"
  else
    docker compose -f "$COMPOSE_FILE" logs -f --tail=50
  fi
}

cmd_test() {
  header "Running Connectivity Tests"

  # Test NameNode
  log "Testing NameNode Web UI..."
  if curl -sf http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus > /dev/null; then
    ok "NameNode is reachable."
  else
    error "NameNode is NOT reachable at http://localhost:9870"
  fi

  # Test HDFS DataNodes
  log "Testing registered DataNodes..."
  LIVE_NODES=$(curl -sf "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState" \
    | python3 -c "import sys,json; d=json.load(sys.stdin); \
      print(d['beans'][0]['NumLiveDataNodes'])" 2>/dev/null || echo "0")
  if [ "$LIVE_NODES" -ge 2 ]; then
    ok "${LIVE_NODES} DataNode(s) live and registered."
  else
    warn "Only ${LIVE_NODES} DataNode(s) reported live (expected 2)."
  fi

  # Test Hive Metastore port
  log "Testing Hive Metastore (port 9083)..."
  if nc -z localhost 9083 2>/dev/null; then
    ok "Hive Metastore is reachable on port 9083."
  else
    error "Hive Metastore is NOT reachable on port 9083."
  fi

  # Test HiveServer2 port
  log "Testing HiveServer2 (port 10000)..."
  if nc -z localhost 10000 2>/dev/null; then
    ok "HiveServer2 is reachable on port 10000."
  else
    error "HiveServer2 is NOT reachable on port 10000."
  fi

  # Test HiveServer2 with beeline
  log "Running beeline smoke test (SHOW DATABASES)..."
  RESULT=$(docker exec hiveserver2 beeline \
    -u "jdbc:hive2://localhost:10000" \
    -e "SHOW DATABASES;" \
    --silent=true 2>&1 || true)

  if echo "$RESULT" | grep -q "default"; then
    ok "Beeline connected successfully. Default database visible."
  else
    warn "Beeline test inconclusive. HiveServer2 may still be initializing."
    echo "    Output: $RESULT"
  fi

  # Test HDFS write
  log "Testing HDFS read/write..."
  docker exec namenode bash -c "echo 'hello hive' | hdfs dfs -put - /tmp/test-write.txt && \
    hdfs dfs -cat /tmp/test-write.txt && \
    hdfs dfs -rm /tmp/test-write.txt" > /dev/null 2>&1 && \
    ok "HDFS read/write successful." || warn "HDFS read/write test failed."

  echo ""
  ok "Tests complete."
}

cmd_clean() {
  header "Cleaning Up Cluster (volumes will be DELETED)"
  read -rp "  Are you sure? This deletes all data. [y/N] " confirm
  if [[ "$confirm" =~ ^[Yy]$ ]]; then
    docker compose -f "$COMPOSE_FILE" down -v --remove-orphans
    ok "Cluster and all volumes removed."
  else
    log "Aborted."
  fi
}

cmd_beeline() {
  log "Opening beeline shell on HiveServer2..."
  docker exec -it hiveserver2 beeline -u "jdbc:hive2://localhost:10000"
}

# ---- DISPATCH ---------------------------------------------------------------
case "${1:-help}" in
  start)   cmd_start ;;
  stop)    cmd_stop ;;
  restart) cmd_restart ;;
  status)  cmd_status ;;
  logs)    cmd_logs "$@" ;;
  test)    cmd_test ;;
  clean)   cmd_clean ;;
  beeline) cmd_beeline ;;
  *)
    echo ""
    echo "Usage: $0 {start|stop|restart|status|logs [service]|test|beeline|clean}"
    echo ""
    echo "  start    — Pull images and start all services"
    echo "  stop     — Stop all services (data preserved)"
    echo "  restart  — Stop then start"
    echo "  status   — Show health of all services + web UI URLs"
    echo "  logs     — Tail logs (optionally for one service)"
    echo "  test     — Run connectivity and smoke tests"
    echo "  beeline  — Open interactive Hive beeline shell"
    echo "  clean    — Stop and delete ALL volumes (data loss!)"
    echo ""
    ;;
esac