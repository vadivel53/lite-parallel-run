$ErrorActionPreference = "Stop"

$env:CASS_RUNNER_URL = "http://127.0.0.1:8081"
$env:YB_RUNNER_URL = "http://127.0.0.1:8082"

$env:REPORT_DIR = "./reports"
$env:BACKFILL_CHECKPOINT_FILE = "./backfill.checkpoint"
$env:TICK_INTERVAL_SEC = "10"

$env:WL_THREADS = "16"
$env:WL_TARGET_QPS = "1000"
$env:WL_DURATION_SEC = "300"
$env:WL_TOTAL_OPS = "0"
$env:WL_KEYSPACE_SIZE = "100000"
$env:WL_PAYLOAD_BYTES = "256"
$env:WL_SEED = "42"
$env:WL_PCT_INSERT = "40"
$env:WL_PCT_UPDATE = "10"
$env:WL_PCT_DELETE = "5"
$env:WL_PCT_READ_POINT = "25"
$env:WL_PCT_READ_PARTITION = "15"
$env:WL_PCT_READ_RANGE = "5"
$env:WL_READ_LIMIT = "100"
$env:WL_RANGE_HOURS = "24"
$env:ASYNC_POOL_SIZE = "32"

if (-not $env:JVM_OPTS) {
  $env:JVM_OPTS = "-Xms512m -Xmx2g -XX:+UseG1GC -XX:MaxGCPauseMillis=100"
}

$jar = Join-Path (Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)) "orchestrator/target/orchestrator.jar"
if (-not (Test-Path $jar)) {
  throw "JAR not found: $jar. Run: mvn -pl orchestrator -am package"
}

java $env:JVM_OPTS.Split(" ") -jar $jar @args
