#!/usr/bin/env bash
# Stop and remove local Docker clusters created by start-local-clusters.sh.

set -euo pipefail

docker rm -f cass1 cass2 cass3 yb1 yb2 yb3 >/dev/null 2>&1 || true
docker network rm cass-net yb-net >/dev/null 2>&1 || true

echo "Stopped and removed local Cassandra/Yugabyte clusters."
