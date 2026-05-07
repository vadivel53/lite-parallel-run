#!/usr/bin/env bash
# Cassandra runner startup script.
# Edit the connection details below for your environment.

set -euo pipefail

# -------- Cassandra connection (REQUIRED) --------
export CASS_CONTACT_POINTS="127.0.0.1:9042"          # comma-separated host:port pairs
export CASS_DATACENTER="datacenter1"                 # e.g. dc1
export CASS_KEYSPACE="load_test"

# Optional auth — comment out if not used
# export CASS_USERNAME="cassandra"
# export CASS_PASSWORD="cassandra"

# Replication strategy used at schema creation
export CASS_REPLICATION="{'class':'SimpleStrategy','replication_factor':1}"
# For a real multi-node test, use NetworkTopologyStrategy, e.g.:
# export CASS_REPLICATION="{'class':'NetworkTopologyStrategy','datacenter1':3}"

# Driver request timeout in ms
export CASS_REQUEST_TIMEOUT_MS="5000"

# HTTP port the runner listens on (orchestrator must point at this)
export RUNNER_PORT="8081"

# -------- JVM tuning --------
JVM_OPTS="${JVM_OPTS:- -Xms512m -Xmx2g -XX:+UseG1GC -XX:MaxGCPauseMillis=100}"

# -------- Launch --------
JAR="$(cd "$(dirname "$0")/.." && pwd)/cassandra-runner/target/cassandra-runner.jar"
if [[ ! -f "$JAR" ]]; then
    echo "ERROR: $JAR not found. Run: mvn -pl cassandra-runner -am package" >&2
    exit 1
fi

echo "Starting Cassandra runner on port $RUNNER_PORT (contact=$CASS_CONTACT_POINTS, dc=$CASS_DATACENTER)"
exec java $JVM_OPTS -jar "$JAR" "$@"
