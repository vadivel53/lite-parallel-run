#!/usr/bin/env bash
# Start local 3-node Cassandra + 3-node YugabyteDB clusters using Docker.

set -euo pipefail

echo "[1/4] Ensuring Docker networks exist..."
docker network create cass-net >/dev/null 2>&1 || true
docker network create yb-net >/dev/null 2>&1 || true

echo "[2/4] Starting Cassandra (3 nodes)..."
docker rm -f cass1 cass2 cass3 >/dev/null 2>&1 || true
docker run -d --name cass1 --network cass-net -p 9042:9042 \
  -e CASSANDRA_CLUSTER_NAME=LocalCassCluster cassandra:3.11 >/dev/null
sleep 45
docker run -d --name cass2 --network cass-net \
  -e CASSANDRA_CLUSTER_NAME=LocalCassCluster -e CASSANDRA_SEEDS=cass1 cassandra:3.11 >/dev/null
sleep 45
docker run -d --name cass3 --network cass-net \
  -e CASSANDRA_CLUSTER_NAME=LocalCassCluster -e CASSANDRA_SEEDS=cass1 cassandra:3.11 >/dev/null

echo "[3/4] Starting YugabyteDB YCQL (3 nodes)..."
docker rm -f yb1 yb2 yb3 >/dev/null 2>&1 || true
docker run -d --name yb1 --network yb-net -p 7001:7000 -p 9043:9042 \
  yugabytedb/yugabyte:latest \
  bash -lc "bin/yugabyted start --advertise_address=yb1 --insecure && tail -f /dev/null" >/dev/null
docker run -d --name yb2 --network yb-net -p 9044:9042 \
  yugabytedb/yugabyte:latest \
  bash -lc "bin/yugabyted start --advertise_address=yb2 --join=yb1 --insecure && tail -f /dev/null" >/dev/null
docker run -d --name yb3 --network yb-net -p 9045:9042 \
  yugabytedb/yugabyte:latest \
  bash -lc "bin/yugabyted start --advertise_address=yb3 --join=yb1 --insecure && tail -f /dev/null" >/dev/null

echo "[4/4] Verifying cluster health..."
sleep 20
docker exec cass1 nodetool status
docker exec yb1 bin/yb-admin --master_addresses yb1:7100,yb2:7100,yb3:7100 list_all_masters

echo "Local clusters are up."
