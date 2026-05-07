$ErrorActionPreference = "Stop"

$root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
$dump = Join-Path $root "dump"
New-Item -ItemType Directory -Force -Path $dump | Out-Null

Write-Host "Exporting Cassandra table..."
docker exec cass1 cqlsh -e "COPY load_test.user_events (user_id,event_time,event_type,payload) TO '/tmp/cassandra_user_events.csv' WITH HEADER=TRUE;"

Write-Host "Exporting Yugabyte table..."
docker exec yb1 bin/ycqlsh yb1 9042 -e "COPY load_test.user_events (user_id,event_time,event_type,payload) TO '/tmp/yugabyte_user_events.csv' WITH HEADER=TRUE;"

Write-Host "Copying files to dump directory..."
docker cp cass1:/tmp/cassandra_user_events.csv "$dump/cassandra_user_events.csv"
docker cp yb1:/tmp/yugabyte_user_events.csv "$dump/yugabyte_user_events.csv"

Write-Host "Row counts:"
docker exec cass1 cqlsh -e "SELECT count(*) FROM load_test.user_events;"
docker exec yb1 bin/ycqlsh yb1 9042 -e "SELECT count(*) FROM load_test.user_events;"

Write-Host "Done. Dumps created in $dump"
