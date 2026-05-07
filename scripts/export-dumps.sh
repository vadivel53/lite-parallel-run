#!/usr/bin/env bash
# Export load_test.user_events from both clusters into ./dump as CSV.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DUMP_DIR="$ROOT_DIR/dump"
mkdir -p "$DUMP_DIR"

echo "Exporting Cassandra table to container CSV..."
docker exec cass1 cqlsh -e "COPY load_test.user_events (user_id,event_time,event_type,payload) TO '/tmp/cassandra_user_events.csv' WITH HEADER=TRUE;"

echo "Exporting Yugabyte table to container CSV..."
docker exec yb1 bin/ycqlsh yb1 9042 -e "COPY load_test.user_events (user_id,event_time,event_type,payload) TO '/tmp/yugabyte_user_events.csv' WITH HEADER=TRUE;"

echo "Copying CSV files to $DUMP_DIR ..."
docker cp cass1:/tmp/cassandra_user_events.csv "$DUMP_DIR/cassandra_user_events.csv"
docker cp yb1:/tmp/yugabyte_user_events.csv "$DUMP_DIR/yugabyte_user_events.csv"

echo "Row counts:"
docker exec cass1 cqlsh -e "SELECT count(*) FROM load_test.user_events;"
docker exec yb1 bin/ycqlsh yb1 9042 -e "SELECT count(*) FROM load_test.user_events;"

echo "Done. Dumps created in $DUMP_DIR."
