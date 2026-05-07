$ErrorActionPreference = "Continue"

docker rm -f cass1 cass2 cass3 yb1 yb2 yb3 *> $null
docker network rm cass-net yb-net *> $null

Write-Host "Stopped and removed local Cassandra/Yugabyte clusters."
