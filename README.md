# Hadoop + Hive Docker Cluster

A production-ready Docker Compose setup with **1 NameNode**, **2 DataNodes**, and a full **Hive** stack (Metastore + HiveServer2), backed by **PostgreSQL**.

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                   Docker Network                    │
│                   (hadoop-net)                      │
│                                                     │
│  ┌────────────┐   ┌────────────┐  ┌─────────────┐  │
│  │  DataNode1 │   │  DataNode2 │  │  PostgreSQL  │  │
│  │  :9864     │   │  :9865     │  │  (metastore) │  │
│  └─────┬──────┘   └─────┬──────┘  └──────┬──────┘  │
│        └────────┬────────┘                │         │
│           ┌─────┴──────┐          ┌───────┴──────┐  │
│           │  NameNode  │          │Hive Metastore│  │
│           │  :9870     │◄────────►│  :9083       │  │
│           │  :9000     │          └───────┬──────┘  │
│           └────────────┘                  │         │
│                                    ┌──────┴──────┐  │
│                                    │ HiveServer2 │  │
│                                    │ :10000      │  │
│                                    │ :10002      │  │
│                                    └─────────────┘  │
└─────────────────────────────────────────────────────┘
```

---

## Service Summary

| Service                  | Image                                      | Port(s)       | Role                          |
|--------------------------|--------------------------------------------|---------------|-------------------------------|
| `namenode`               | bde2020/hadoop-namenode:3.2.1-java8        | 9870, 9000    | HDFS NameNode                 |
| `datanode1`              | bde2020/hadoop-datanode:3.2.1-java8        | 9864          | HDFS DataNode #1              |
| `datanode2`              | bde2020/hadoop-datanode:3.2.1-java8        | 9865          | HDFS DataNode #2              |
| `hive-metastore-postgresql` | postgres:14-alpine                      | (internal)    | Hive metastore database       |
| `hive-metastore`         | bde2020/hive:2.3.2-postgresql-metastore    | 9083          | Hive Metastore (Thrift)       |
| `hiveserver2`            | bde2020/hive:2.3.2-postgresql-metastore    | 10000, 10002  | HiveServer2 (JDBC/ODBC)       |
| `hdfs-init`              | bde2020/hadoop-namenode:3.2.1-java8        | —             | One-shot HDFS dir init        |

---

## Quick Start

### Prerequisites
- Docker ≥ 20.10
- Docker Compose ≥ 2.0
- ~8 GB free RAM recommended

### 1. Start the cluster

```bash
chmod +x cluster.sh
./cluster.sh start
```

First boot takes **3–5 minutes** as images are pulled and services initialize in order.

### 2. Check health

```bash
./cluster.sh status
```

All services should show `running / healthy`.

### 3. Run smoke tests

```bash
./cluster.sh test
```

### 4. Open Hive shell (beeline)

```bash
./cluster.sh beeline
```

Then try:
```sql
SHOW DATABASES;
CREATE DATABASE test_db;
USE test_db;
CREATE TABLE hello (id INT, name STRING);
INSERT INTO hello VALUES (1, 'world');
SELECT * FROM hello;
```

---

## Web UIs

| Service        | URL                        |
|----------------|----------------------------|
| NameNode UI    | http://localhost:9870       |
| DataNode 1 UI  | http://localhost:9864       |
| DataNode 2 UI  | http://localhost:9865       |
| HiveServer2 UI | http://localhost:10002      |

---

## Connection Details

| Protocol       | Address                            |
|----------------|------------------------------------|
| HDFS RPC       | `hdfs://localhost:9000`            |
| Hive JDBC      | `jdbc:hive2://localhost:10000`     |
| Metastore      | `thrift://localhost:9083`          |

---

## Management Commands

```bash
./cluster.sh start          # Start all services
./cluster.sh stop           # Stop all services (data preserved)
./cluster.sh restart        # Stop + start
./cluster.sh status         # Health + URLs overview
./cluster.sh logs           # Tail all logs
./cluster.sh logs namenode  # Tail logs for a specific service
./cluster.sh test           # Connectivity + smoke tests
./cluster.sh beeline        # Interactive Hive shell
./cluster.sh clean          # DESTROY all containers and volumes
```

---

## Startup Order

Services are started with enforced dependency ordering and health checks:

```
PostgreSQL ──► NameNode ──► DataNode1 ┐
                       └──► DataNode2 ├──► hdfs-init ──► Hive Metastore ──► HiveServer2
```

---

## Configuration Files

| File                      | Purpose                                   |
|---------------------------|-------------------------------------------|
| `docker-compose.yml`      | Main service definitions                  |
| `hadoop.env`              | Shared Hadoop/YARN/MapReduce config       |
| `conf/hive-site.xml`      | Hive configuration (metastore, warehouse) |
| `scripts/namenode-entrypoint.sh`    | Formats HDFS on first run     |
| `scripts/hdfs-init.sh`    | Creates Hive warehouse directories        |
| `scripts/metastore-entrypoint.sh`  | Inits schema, starts metastore|
| `scripts/hiveserver2-entrypoint.sh`| Waits for metastore, starts HS2|

---

## Tuning

- **Replication factor**: set via `HDFS_CONF_dfs_replication=2` in `hadoop.env`
- **Memory**: adjust `MAPRED_CONF_mapreduce_map_memory_mb` in `hadoop.env`
- **Hive engine**: switch to Tez by setting `hive.execution.engine=tez` in `conf/hive-site.xml`
- **Add more DataNodes**: duplicate the `datanode2` block in `docker-compose.yml` with a new name/port

---

## Stopping & Cleanup

```bash
# Stop (preserves data volumes)
./cluster.sh stop

# Full cleanup — deletes all HDFS and metastore data
./cluster.sh clean
```