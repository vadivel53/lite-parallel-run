$ErrorActionPreference = "Stop"

$env:YB_CONTACT_POINTS = "127.0.0.1:9043,127.0.0.1:9044,127.0.0.1:9045"
$env:YB_DATACENTER = "datacenter1"
$env:YB_KEYSPACE = "load_test"
$env:YB_REPLICATION = "{'class':'SimpleStrategy','replication_factor':3}"
$env:YB_REQUEST_TIMEOUT_MS = "5000"
$env:RUNNER_PORT = "8082"

if (-not $env:JVM_OPTS) {
  $env:JVM_OPTS = "-Xms512m -Xmx2g -XX:+UseG1GC -XX:MaxGCPauseMillis=100"
}

$jar = Join-Path (Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)) "yugabyte-runner/target/yugabyte-runner.jar"
if (-not (Test-Path $jar)) {
  throw "JAR not found: $jar. Run: mvn -pl yugabyte-runner -am package"
}

Write-Host "Starting Yugabyte runner on port $env:RUNNER_PORT"
java $env:JVM_OPTS.Split(" ") -jar $jar @args
