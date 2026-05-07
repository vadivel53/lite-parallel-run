$ErrorActionPreference = "Stop"

Write-Host "[1/4] Ensuring Docker networks exist..."
docker network create cass-net *> $null
docker network create yb-net *> $null

Write-Host "[2/4] Starting Cassandra (3 nodes)..."
docker rm -f cass1 cass2 cass3 *> $null
docker run -d --name cass1 --network cass-net -p 9042:9042 -e CASSANDRA_CLUSTER_NAME=LocalCassCluster cassandra:3.11 *> $null
Start-Sleep -Seconds 45
docker run -d --name cass2 --network cass-net -e CASSANDRA_CLUSTER_NAME=LocalCassCluster -e CASSANDRA_SEEDS=cass1 cassandra:3.11 *> $null
Start-Sleep -Seconds 45
docker run -d --name cass3 --network cass-net -e CASSANDRA_CLUSTER_NAME=LocalCassCluster -e CASSANDRA_SEEDS=cass1 cassandra:3.11 *> $null

Write-Host "[3/4] Starting Yugabyte (3 nodes)..."
docker rm -f yb1 yb2 yb3 *> $null
docker run -d --name yb1 --network yb-net -p 7001:7000 -p 9043:9042 yugabytedb/yugabyte:latest bash -lc "bin/yugabyted start --advertise_address=yb1 --insecure && tail -f /dev/null" *> $null
docker run -d --name yb2 --network yb-net -p 9044:9042 yugabytedb/yugabyte:latest bash -lc "bin/yugabyted start --advertise_address=yb2 --join=yb1 --insecure && tail -f /dev/null" *> $null
docker run -d --name yb3 --network yb-net -p 9045:9042 yugabytedb/yugabyte:latest bash -lc "bin/yugabyted start --advertise_address=yb3 --join=yb1 --insecure && tail -f /dev/null" *> $null

Write-Host "[4/4] Verifying cluster health..."
Start-Sleep -Seconds 20
docker exec cass1 nodetool status
docker exec yb1 bin/yb-admin --master_addresses yb1:7100,yb2:7100,yb3:7100 list_all_masters

Write-Host "Local clusters are up."
