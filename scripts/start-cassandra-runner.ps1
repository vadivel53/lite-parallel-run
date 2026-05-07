$ErrorActionPreference = "Stop"

$env:CASS_CONTACT_POINTS = "127.0.0.1:9042"
$env:CASS_DATACENTER = "datacenter1"
$env:CASS_KEYSPACE = "load_test"
$env:CASS_REPLICATION = "{'class':'SimpleStrategy','replication_factor':3}"
$env:CASS_REQUEST_TIMEOUT_MS = "5000"
$env:RUNNER_PORT = "8081"

if (-not $env:JVM_OPTS) {
  $env:JVM_OPTS = "-Xms512m -Xmx2g -XX:+UseG1GC -XX:MaxGCPauseMillis=100"
}

$jar = Join-Path (Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)) "cassandra-runner/target/cassandra-runner.jar"
if (-not (Test-Path $jar)) {
  throw "JAR not found: $jar. Run: mvn -pl cassandra-runner -am package"
}

Write-Host "Starting Cassandra runner on port $env:RUNNER_PORT"
java $env:JVM_OPTS.Split(" ") -jar $jar @args
