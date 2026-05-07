#!/usr/bin/env bash
# Yugabyte (YCQL) runner startup script.
# Edit the connection details below for your environment.

set -euo pipefail

# -------- YugabyteDB YCQL connection (REQUIRED) --------
# YugabyteDB exposes YCQL on port 9042 by default (the same as Cassandra).
export YB_CONTACT_POINTS="127.0.0.1:9042"
# YCQL default DC is 'datacenter1' unless you have a multi-region YB cluster.
export YB_DATACENTER="datacenter1"
export YB_KEYSPACE="load_test"

# Optional auth
# export YB_USERNAME="yugabyte"
# export YB_PASSWORD="yugabyte"

# Replication
export YB_REPLICATION="{'class':'SimpleStrategy','replication_factor':1}"

export YB_REQUEST_TIMEOUT_MS="5000"
export RUNNER_PORT="8082"

# -------- JVM tuning --------
JVM_OPTS="${JVM_OPTS:- -Xms512m -Xmx2g -XX:+UseG1GC -XX:MaxGCPauseMillis=100}"

# -------- Launch --------
JAR="$(cd "$(dirname "$0")/.." && pwd)/yugabyte-runner/target/yugabyte-runner.jar"
if [[ ! -f "$JAR" ]]; then
    echo "ERROR: $JAR not found. Run: mvn -pl yugabyte-runner -am package" >&2
    exit 1
fi

echo "Starting Yugabyte runner on port $RUNNER_PORT (contact=$YB_CONTACT_POINTS, dc=$YB_DATACENTER)"
exec java $JVM_OPTS -jar "$JAR" "$@"
