package com.example.dbtester.orchestrator;

import com.example.dbtester.orchestrator.client.RunnerClient;
import com.example.dbtester.orchestrator.phase.BackfillEngine;
import com.example.dbtester.orchestrator.phase.DualReadVerifier;
import com.example.dbtester.orchestrator.phase.DualWriteCoordinator;
import com.example.dbtester.orchestrator.phase.MigrationPhase;
import com.example.dbtester.orchestrator.report.Reporter;
import com.example.dbtester.orchestrator.workload.WorkloadConfig;
import com.example.dbtester.orchestrator.workload.WorkloadRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Orchestrator entry point.
 *
 * Usage examples:
 *   orchestrator run --phase DUAL_WRITE
 *   orchestrator run --phase DUAL_READ_VERIFY --duration 300
 *   orchestrator backfill
 *   orchestrator run --all-phases       (DUAL_WRITE -> BACKFILL -> DUAL_READ_VERIFY -> SWITCH_READS -> YB_ONLY)
 *
 * Connection details for the runners are passed via env vars:
 *   CASS_RUNNER_URL   default http://127.0.0.1:8081
 *   YB_RUNNER_URL     default http://127.0.0.1:8082
 *   REPORT_DIR        default ./reports
 *   TICK_INTERVAL_SEC default 10
 *
 * Workload tuning via WL_* env vars (see WorkloadConfig).
 */
@Command(name = "orchestrator", mixinStandardHelpOptions = true, version = "db-parallel-tester 1.0.0",
         subcommands = {OrchestratorMain.RunCmd.class, OrchestratorMain.BackfillCmd.class},
         description = "Drives the Cassandra <-> YugabyteDB migration test.")
public final class OrchestratorMain implements Callable<Integer> {

    private static final Logger log = LoggerFactory.getLogger(OrchestratorMain.class);

    public static void main(String[] args) {
        int code = new CommandLine(new OrchestratorMain()).execute(args);
        System.exit(code);
    }

    @Override public Integer call() {
        // No subcommand -> print help.
        new CommandLine(this).usage(System.out);
        return 0;
    }

    // ---------------------------------------------------------------------
    @Command(name = "run", description = "Run the workload in one or all phases.")
    public static final class RunCmd implements Callable<Integer> {

        @Option(names = "--phase",
                description = "One of: DUAL_WRITE, BACKFILL, DUAL_READ_VERIFY, SWITCH_READS, YB_ONLY. "
                        + "Ignored if --all-phases is given.")
        private MigrationPhase phase = MigrationPhase.DUAL_WRITE;

        @Option(names = "--all-phases",
                description = "Run the full migration sequence: "
                        + "DUAL_WRITE -> BACKFILL -> DUAL_READ_VERIFY -> SWITCH_READS -> YB_ONLY. "
                        + "Each non-backfill phase runs for --duration seconds.")
        private boolean allPhases;

        @Option(names = "--duration",
                description = "Override WL_DURATION_SEC for this invocation (per phase when --all-phases).")
        private Long durationOverride;

        @Override public Integer call() throws Exception {
            return new OrchestratorMain().runWorkload(phase, allPhases, durationOverride);
        }
    }

    @Command(name = "backfill", description = "Run only the Cassandra->Yugabyte backfill.")
    public static final class BackfillCmd implements Callable<Integer> {
        @Option(names = "--page-size", description = "Rows per scan page (default 1000)")
        int pageSize = 1000;
        @Option(names = "--writer-threads", description = "YB write concurrency (default 8)")
        int writerThreads = 8;

        @Override public Integer call() throws Exception {
            return new OrchestratorMain().runBackfillOnly(pageSize, writerThreads);
        }
    }

    // ---------------------------------------------------------------------

    private int runWorkload(MigrationPhase phase, boolean allPhases, Long durationOverride) throws Exception {
        Context ctx = bootstrap();

        WorkloadConfig wcfg = WorkloadConfig.fromEnv();
        if (durationOverride != null && durationOverride > 0) {
            wcfg = new WorkloadConfig.Builder()
                    .threads(wcfg.threads).targetQps(wcfg.targetQps)
                    .durationSec(durationOverride).totalOps(wcfg.totalOps)
                    .keyspaceSize(wcfg.keyspaceSize).payloadBytes(wcfg.payloadBytes).seed(wcfg.seed)
                    .pctInsert(wcfg.pctInsert).pctUpdate(wcfg.pctUpdate).pctDelete(wcfg.pctDelete)
                    .pctReadPoint(wcfg.pctReadPoint).pctReadPartition(wcfg.pctReadPartition)
                    .pctReadRange(wcfg.pctReadRange)
                    .readLimit(wcfg.readLimit).rangeHours(wcfg.rangeHours)
                    .build();
        }

        try {
            // Make sure schemas exist on both clusters before any traffic.
            log.info("Initializing schemas on both runners...");
            ctx.cassandra.initSchema();
            ctx.yugabyte.initSchema();

            MigrationPhase finalPhase = phase;
            if (allPhases) {
                // Run DUAL_WRITE first.
                runPhase(ctx, MigrationPhase.DUAL_WRITE, wcfg);
                // Backfill in the middle (after some initial data exists on Cassandra).
                runBackfill(ctx, 1000, 8);
                // Then verify, switch, decommission.
                for (MigrationPhase p : List.of(
                        MigrationPhase.DUAL_READ_VERIFY,
                        MigrationPhase.SWITCH_READS,
                        MigrationPhase.YB_ONLY)) {
                    runPhase(ctx, p, wcfg);
                    finalPhase = p;
                }
            } else if (phase == MigrationPhase.BACKFILL) {
                runBackfill(ctx, 1000, 8);
                finalPhase = MigrationPhase.BACKFILL;
            } else {
                runPhase(ctx, phase, wcfg);
            }

            ctx.reporter.emitFinalSummary(finalPhase, ctx.lastOpsIssued);
            return 0;
        } finally {
            ctx.shutdown();
        }
    }

    private int runBackfillOnly(int pageSize, int writerThreads) throws Exception {
        Context ctx = bootstrap();
        try {
            ctx.cassandra.initSchema();
            ctx.yugabyte.initSchema();
            runBackfill(ctx, pageSize, writerThreads);
            ctx.reporter.emitFinalSummary(MigrationPhase.BACKFILL, 0L);
            return 0;
        } finally {
            ctx.shutdown();
        }
    }

    private void runPhase(Context ctx, MigrationPhase phase, WorkloadConfig wcfg) throws InterruptedException {
        log.info("=== Entering phase {} ===", phase);

        WorkloadRunner workload = new WorkloadRunner(wcfg, ctx.writeCoord, ctx.readVerifier, phase);

        ScheduledExecutorService tickExec = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "metrics-tick"); t.setDaemon(true); return t;
        });
        long tickSec = parseLongEnv("TICK_INTERVAL_SEC", 10L);
        tickExec.scheduleAtFixedRate(
                () -> ctx.reporter.emitTick(phase, workload.opsIssued()),
                tickSec, tickSec, TimeUnit.SECONDS);

        try {
            workload.run();
        } finally {
            tickExec.shutdownNow();
            tickExec.awaitTermination(5, TimeUnit.SECONDS);
            ctx.reporter.emitTick(phase, workload.opsIssued()); // final tick for this phase
            ctx.lastOpsIssued = workload.opsIssued();
        }

        log.info("=== Phase {} complete: opsIssued={} ===", phase, workload.opsIssued());
    }

    private void runBackfill(Context ctx, int pageSize, int writerThreads) throws Exception {
        log.info("=== Entering phase BACKFILL ===");
        Path checkpoint = Paths.get(System.getenv().getOrDefault(
                "BACKFILL_CHECKPOINT_FILE", "./backfill.checkpoint"));
        BackfillEngine engine = new BackfillEngine(
                ctx.cassandra, ctx.yugabyte, checkpoint, pageSize, writerThreads);
        BackfillEngine.Result r = engine.run();
        log.info("Backfill result: scanned={} copied={} failed={} done={}",
                r.rowsScanned, r.rowsCopied, r.rowsFailed, r.exhausted);
    }

    // ---------------------------------------------------------------------

    private Context bootstrap() throws Exception {
        String cassUrl = System.getenv().getOrDefault("CASS_RUNNER_URL", "http://127.0.0.1:8081");
        String ybUrl   = System.getenv().getOrDefault("YB_RUNNER_URL",   "http://127.0.0.1:8082");
        Path reportDir = Paths.get(System.getenv().getOrDefault("REPORT_DIR", "./reports"));

        log.info("Cassandra runner @ {}", cassUrl);
        log.info("Yugabyte runner  @ {}", ybUrl);
        log.info("Reports          -> {}", reportDir.toAbsolutePath());

        RunnerClient cassandra = new RunnerClient("cassandra", cassUrl, Duration.ofSeconds(30));
        RunnerClient yugabyte  = new RunnerClient("yugabyte",  ybUrl,   Duration.ofSeconds(30));

        if (!cassandra.ping()) throw new IllegalStateException("Cassandra runner unreachable at " + cassUrl);
        if (!yugabyte.ping())  throw new IllegalStateException("Yugabyte runner unreachable at "  + ybUrl);

        ExecutorService asyncWritePool = Executors.newFixedThreadPool(
                Integer.parseInt(System.getenv().getOrDefault("ASYNC_POOL_SIZE", "32")),
                r -> { Thread t = new Thread(r, "async-side"); t.setDaemon(true); return t; });

        DualWriteCoordinator writeCoord = new DualWriteCoordinator(cassandra, yugabyte, asyncWritePool);
        DualReadVerifier readVerifier   = new DualReadVerifier(cassandra, yugabyte, asyncWritePool);

        Reporter reporter = new Reporter(reportDir, cassandra, yugabyte, writeCoord, readVerifier);
        reporter.init();

        return new Context(cassandra, yugabyte, writeCoord, readVerifier, reporter, asyncWritePool);
    }

    private static long parseLongEnv(String name, long def) {
        String v = System.getenv(name);
        if (v == null) v = System.getProperty(name);
        return (v == null || v.isBlank()) ? def : Long.parseLong(v.trim());
    }

    private static final class Context {
        final RunnerClient cassandra;
        final RunnerClient yugabyte;
        final DualWriteCoordinator writeCoord;
        final DualReadVerifier readVerifier;
        final Reporter reporter;
        final ExecutorService asyncPool;
        long lastOpsIssued;

        Context(RunnerClient c, RunnerClient y,
                DualWriteCoordinator wc, DualReadVerifier rv,
                Reporter r, ExecutorService pool) {
            this.cassandra = c;
            this.yugabyte = y;
            this.writeCoord = wc;
            this.readVerifier = rv;
            this.reporter = r;
            this.asyncPool = pool;
        }

        void shutdown() {
            asyncPool.shutdown();
            try { asyncPool.awaitTermination(10, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}
        }
    }
}
