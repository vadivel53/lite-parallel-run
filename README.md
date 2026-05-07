# db-parallel-tester

Load tester for validating a phased migration from **Apache Cassandra** to **YugabyteDB (YCQL)** without
application downtime or data loss. It runs alongside (or in front of) a real workload and validates
that both clusters stay in sync at every stage of the migration.

## Why three JVMs?

The Apache Cassandra DataStax driver (`com.datastax.oss:java-driver-core`) and the YugabyteDB YCQL
driver (`com.yugabyte:java-driver-core`) **share the same Java package names** —
`com.datastax.oss.driver.*`. They cannot coexist on the same classpath. We therefore split the
project into three processes:

```
                 ┌──────────────────────┐
                 │     orchestrator     │  no driver deps
                 │  (workload, phases,  │  picks ops, drives traffic,
                 │   verify, reports)   │  fetches metrics
                 └──────────┬───────────┘
                            │ HTTP (Javalin)
              ┌─────────────┴─────────────┐
              ▼                           ▼
    ┌──────────────────┐        ┌──────────────────┐
    │ cassandra-runner │        │ yugabyte-runner  │
    │  DataStax driver │        │   YB YCQL driver │
    └────────┬─────────┘        └────────┬─────────┘
             │ CQL                       │ YCQL
             ▼                           ▼
    ┌──────────────────┐        ┌──────────────────┐
    │ Cassandra cluster│        │ Yugabyte cluster │
    └──────────────────┘        └──────────────────┘
```

Each runner is a small HTTP service exposing the same contract (`/op/insert`, `/op/read`, `/op/scan`, …).
The orchestrator makes the same call against both runners and compares results.

## Schema

```sql
CREATE KEYSPACE IF NOT EXISTS load_test
    WITH REPLICATION = {'class':'SimpleStrategy','replication_factor':1};

CREATE TABLE IF NOT EXISTS load_test.user_events (
    user_id    uuid,
    event_time timestamp,
    event_type text,
    payload    text,
    PRIMARY KEY (user_id, event_time)
) WITH CLUSTERING ORDER BY (event_time DESC);
```

The runners create this schema automatically on startup.

## Migration phases

| Phase              | Writes                             | Reads                  | Notes                                                   |
|--------------------|------------------------------------|------------------------|---------------------------------------------------------|
| `DUAL_WRITE`       | Cassandra (source of truth) + YB   | Cassandra              | If Cassandra fails → request fails. If YB fails → log + count, request still succeeds. |
| `BACKFILL`         | (none from workload)               | (none from workload)   | Paginated scan Cassandra → YB with checkpointing.       |
| `DUAL_READ_VERIFY` | Cassandra (SoT) + YB               | Both, compared         | User sees Cassandra's response. Mismatches counted.     |
| `SWITCH_READS`     | Cassandra (SoT) + YB               | YB primary, Cass shadow| Validates YB serving traffic. Easy rollback to Cass.    |
| `YB_ONLY`          | YB                                 | YB                     | Cassandra decommissioned.                               |

## Build

Requires Java 17+ and Maven 3.8+.

```bash
mvn -DskipTests clean package
```

This produces three executable fat JARs:

- `cassandra-runner/target/cassandra-runner.jar`
- `yugabyte-runner/target/yugabyte-runner.jar`
- `orchestrator/target/orchestrator.jar`

## Run

All connection details are passed via environment variables in the start scripts —
no host/port is baked into the code.

### Local Docker quickstart (recommended)

This repository now includes scripts to run a full local environment:

- 3-node Cassandra cluster
- 3-node Yugabyte YCQL cluster
- Cassandra runner + Yugabyte runner + orchestrator
- CSV dump export from both databases

Build once first:

```bash
mvn clean package
```

Start local clusters:

```bash
# Linux/macOS
./scripts/start-local-clusters.sh

# Windows PowerShell
powershell -ExecutionPolicy Bypass -File .\scripts\start-local-clusters.ps1
```

Start runners:

```bash
# Linux/macOS
./scripts/start-cassandra-runner.sh
./scripts/start-yugabyte-runner.sh

# Windows PowerShell (run in separate terminals)
powershell -ExecutionPolicy Bypass -File .\scripts\start-cassandra-runner.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\start-yugabyte-runner.ps1
```

Run orchestrator for 5 minutes (DUAL_WRITE):

```bash
# Linux/macOS
./scripts/start-orchestrator.sh run --phase DUAL_WRITE

# Windows PowerShell
powershell -ExecutionPolicy Bypass -File .\scripts\start-orchestrator.ps1 run --phase DUAL_WRITE
```

Export data from both databases into `./dump`:

```bash
# Linux/macOS
./scripts/export-dumps.sh

# Windows PowerShell
powershell -ExecutionPolicy Bypass -File .\scripts\export-dumps.ps1
```

Stop local clusters:

```bash
# Linux/macOS
./scripts/stop-local-clusters.sh

# Windows PowerShell
powershell -ExecutionPolicy Bypass -File .\scripts\stop-local-clusters.ps1
```

### 1. Start the Cassandra runner

```bash
# Edit scripts/start-cassandra-runner.sh first to point at your Cassandra cluster.
./scripts/start-cassandra-runner.sh
```

### 2. Start the Yugabyte runner

```bash
# Edit scripts/start-yugabyte-runner.sh first.
./scripts/start-yugabyte-runner.sh
```

Both runners log `runner HTTP server started on port …` once ready.

### 3. Drive the workload from the orchestrator

```bash
# Edit scripts/start-orchestrator.sh to tune the workload (threads/QPS/duration/mix).

# Run a single phase
./scripts/start-orchestrator.sh run --phase DUAL_WRITE

# Run only the backfill
./scripts/start-orchestrator.sh backfill --page-size 1000 --writer-threads 16

# Run the full sequence: DUAL_WRITE → BACKFILL → DUAL_READ_VERIFY → SWITCH_READS → YB_ONLY
./scripts/start-orchestrator.sh run --all-phases --duration 300
```

## Configuration reference

### Cassandra runner (env vars)
| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `CASS_CONTACT_POINTS` | yes | – | Comma-separated `host:port` |
| `CASS_DATACENTER`     | yes | – | Local DC name |
| `CASS_KEYSPACE`       | no  | `load_test` | |
| `CASS_USERNAME` / `CASS_PASSWORD` | no | – | Plain auth |
| `CASS_REPLICATION`    | no  | `SimpleStrategy/RF=1` | CQL `WITH REPLICATION = …` clause |
| `CASS_REQUEST_TIMEOUT_MS` | no | `5000` | |
| `RUNNER_PORT`         | no  | `8081` | HTTP port the orchestrator targets |

### Yugabyte runner (env vars)
Same shape with `YB_*` prefix; `RUNNER_PORT` defaults to `8082`.

### Orchestrator workload (env vars)
| Variable | Default | Description |
|----------|---------|-------------|
| `WL_THREADS`           | 16     | Concurrent worker threads |
| `WL_TARGET_QPS`        | 1000   | Cluster-wide target QPS (0 = unbounded) |
| `WL_DURATION_SEC`      | 60     | Per-phase duration |
| `WL_TOTAL_OPS`         | 0      | Hard cap on ops (0 = unbounded) |
| `WL_KEYSPACE_SIZE`     | 100000 | Distinct user_ids generated |
| `WL_PAYLOAD_BYTES`     | 256    | Payload column size |
| `WL_SEED`              | 42     | PRNG seed (deterministic user_id mapping) |
| `WL_PCT_INSERT`        | 40     | Operation mix (must sum to 100) |
| `WL_PCT_UPDATE`        | 10     | |
| `WL_PCT_DELETE`        | 5      | |
| `WL_PCT_READ_POINT`    | 25     | |
| `WL_PCT_READ_PARTITION`| 15     | |
| `WL_PCT_READ_RANGE`    | 5      | |
| `WL_READ_LIMIT`        | 100    | LIMIT for partition/range reads |
| `WL_RANGE_HOURS`       | 24     | Range read window width |
| `ASYNC_POOL_SIZE`      | 32     | Threads for parallel dual-side ops |
| `TICK_INTERVAL_SEC`    | 10     | CSV/console reporting cadence |
| `REPORT_DIR`           | `./reports` | Output directory |
| `BACKFILL_CHECKPOINT_FILE` | `./backfill.checkpoint` | Resume state file |

## Output

After a run, `./reports/` contains:

- **`metrics.csv`** — per-tick, per-cluster, per-operation rows: `success / failure / timeout / unavailable / notFound / errorRate / min / mean / p50 / p95 / p99 / p999 / max latency (ms) / nodes / heap`.
- **`divergence.csv`** — per-tick dual-write and dual-read divergence counters.
- **`summary.json`** — full final snapshot, including HdrHistogram percentiles, per-error-class counts, mismatch samples (up to 50 keys), and JVM gauges.
- **Console summary** — printed once at end of run (also visible during ticks).

### What to look for in the report

| Counter | Meaning |
|---------|---------|
| `dualWrite.cassOnlySuccess` > 0 | YB write failures during dual-write — investigate before promoting reads. |
| `dualWrite.bothFailed` > 0 | Real outage on both sides — workload-side issue or shared dependency. |
| `dualRead.mismatch` > 0 | Same row, different column values — clock skew, lost update, or write-loss bug. |
| `dualRead.missingYb` > 0 | Rows in Cassandra not in YB — backfill didn't complete or replication lag. |
| `dualRead.missingCass` > 0 | Rows in YB not in Cassandra — unexpected; investigate. |
| Latency p99 jump on YB | Tune `YB_REQUEST_TIMEOUT_MS`, pool size, or check YB tablet placement. |

## Layout

```
db-parallel-tester/
├── pom.xml                       # parent
├── common/                       # shared DTOs, metrics, HTTP harness — no driver deps
├── cassandra-runner/             # uses com.datastax.oss:java-driver-core 4.17.0
├── yugabyte-runner/              # uses com.yugabyte:java-driver-core 4.19.0-yb-1
├── orchestrator/                 # workload, phases, dual-write/read, reporting
└── scripts/                      # start/stop clusters, start runners, start orchestrator, export dumps (.sh + .ps1)
```
## build and run
mvn -DskipTests clean package
# edit scripts/start-*.sh with your cluster contact points
./scripts/start-cassandra-runner.sh    # terminal 1
./scripts/start-yugabyte-runner.sh     # terminal 2
./scripts/start-orchestrator.sh run --all-phases --duration 300   # terminal 3
## Notes & caveats

- **Cassandra is the source of truth** in dual-write phases. If Cassandra fails, the request fails
  even if YB succeeded — this matches the "no data loss in production" guarantee while letting
  YB warm up.
- The workload uses a **seeded PRNG** for `user_id` generation, so deletes/updates frequently target
  pre-existing partitions; that gives realistic read/write conflicts under load.
- Backfill is **resumable**: if interrupted, restart with the same `BACKFILL_CHECKPOINT_FILE`.
  When complete, the file contains the literal string `DONE`.
- For high-concurrency runs, prefer larger `WL_THREADS` over higher `WL_TARGET_QPS` — the rate
  limiter caps issued ops globally, not per thread.
- The YugabyteDB YCQL driver supports the same `LOCAL_QUORUM`/`QUORUM` consistency levels as
  Cassandra; the runners default to `LOCAL_QUORUM` (Cassandra) and `QUORUM` (YB). Tune in
  `CassandraRunnerMain` / `YugabyteRunnerMain` if your topology requires it.
