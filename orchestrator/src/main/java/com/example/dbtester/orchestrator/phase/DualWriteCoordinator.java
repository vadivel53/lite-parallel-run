package com.example.dbtester.orchestrator.phase;

import com.example.dbtester.common.dto.DeleteRequest;
import com.example.dbtester.common.dto.OperationResult;
import com.example.dbtester.common.dto.UserEvent;
import com.example.dbtester.orchestrator.client.RunnerClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.LongAdder;

/**
 * Executes a write against both clusters according to the current phase, with
 * Cassandra as the "source of truth": if Cassandra fails, the operation fails;
 * if Yugabyte fails, the failure is logged and counted but the operation succeeds.
 *
 * Both writes run in parallel (Cassandra synchronously on the calling thread,
 * YB on the supplied executor) so single-write latency is bounded by the slower side.
 */
public final class DualWriteCoordinator {

    private static final Logger log = LoggerFactory.getLogger(DualWriteCoordinator.class);

    private final RunnerClient cassandra;
    private final RunnerClient yugabyte;
    private final ExecutorService asyncWriteExec;

    // Dual-write divergence counters — surfaced in the final report.
    private final LongAdder bothSuccess     = new LongAdder();
    private final LongAdder cassOnlySuccess = new LongAdder();
    private final LongAdder ybOnlySuccess   = new LongAdder();
    private final LongAdder bothFailed      = new LongAdder();
    private final LongAdder ybSkippedDueToCassandraFail = new LongAdder();

    public DualWriteCoordinator(RunnerClient cassandra, RunnerClient yugabyte,
                                ExecutorService asyncWriteExec) {
        this.cassandra = cassandra;
        this.yugabyte = yugabyte;
        this.asyncWriteExec = asyncWriteExec;
    }

    public OperationResult insert(MigrationPhase phase, UserEvent e) {
        return runWrite(phase,
                () -> cassandra.insert(e),
                () -> yugabyte.insert(e),
                "INSERT");
    }

    public OperationResult update(MigrationPhase phase, UserEvent e) {
        return runWrite(phase,
                () -> cassandra.update(e),
                () -> yugabyte.update(e),
                "UPDATE");
    }

    public OperationResult delete(MigrationPhase phase, DeleteRequest r) {
        return runWrite(phase,
                () -> cassandra.delete(r),
                () -> yugabyte.delete(r),
                "DELETE");
    }

    /**
     * Execute the write according to phase rules.
     *
     *  - If only Cassandra writes: just call Cassandra.
     *  - If only Yugabyte writes (YB_ONLY): just call Yugabyte.
     *  - If both: launch YB async (fire-and-forget), call Cassandra synchronously.
     *    Cassandra's outcome decides the user-visible result. We still wait briefly
     *    for the YB result to update divergence counters before returning, so the
     *    metrics are always accurate.
     */
    private OperationResult runWrite(MigrationPhase phase,
                                     java.util.function.Supplier<OperationResult> cassFn,
                                     java.util.function.Supplier<OperationResult> ybFn,
                                     String opName) {

        boolean doCass = phase.writesCassandra();
        boolean doYb   = phase.writesYugabyte();

        if (doCass && !doYb) {
            return cassFn.get();
        }
        if (!doCass && doYb) {
            return ybFn.get();
        }
        if (!doCass) {
            // shouldn't happen — caller should not invoke a write op in a phase with no writes
            throw new IllegalStateException("Phase " + phase + " has no writes configured");
        }

        // Dual-write path.
        CompletableFuture<OperationResult> ybFuture =
                CompletableFuture.supplyAsync(ybFn, asyncWriteExec);

        OperationResult cassResult = cassFn.get();

        OperationResult ybResult;
        try {
            ybResult = ybFuture.get();   // block until YB returns; bounded by driver request timeout
        } catch (Exception ex) {
            log.warn("[dual-write/{}] YB future error: {}", opName, ex.toString());
            ybResult = new OperationResult(
                    OperationResult.Status.FAILED, 0L,
                    ex.getClass().getSimpleName(), ex.getMessage(), null);
        }

        boolean cassOk = cassResult.getStatus() == OperationResult.Status.SUCCESS;
        boolean ybOk   = ybResult.getStatus()   == OperationResult.Status.SUCCESS;

        if (cassOk && ybOk) {
            bothSuccess.increment();
        } else if (cassOk) {
            cassOnlySuccess.increment();
            log.warn("[dual-write/{}] Cassandra OK, YB FAILED: {} {}", opName,
                    ybResult.getErrorClass(), ybResult.getErrorMessage());
        } else if (ybOk) {
            ybOnlySuccess.increment();
            log.warn("[dual-write/{}] Cassandra FAILED, YB OK — request will fail per SoT rule: {} {}",
                    opName, cassResult.getErrorClass(), cassResult.getErrorMessage());
        } else {
            bothFailed.increment();
        }

        // Cassandra's result is what the caller sees (source of truth).
        return cassResult;
    }

    public Snapshot snapshot() {
        return new Snapshot(
                bothSuccess.sum(),
                cassOnlySuccess.sum(),
                ybOnlySuccess.sum(),
                bothFailed.sum(),
                ybSkippedDueToCassandraFail.sum());
    }

    public static final class Snapshot {
        public final long bothSuccess;
        public final long cassOnlySuccess;
        public final long ybOnlySuccess;
        public final long bothFailed;
        public final long ybSkippedDueToCassandraFail;

        public Snapshot(long bothSuccess, long cassOnlySuccess, long ybOnlySuccess,
                        long bothFailed, long ybSkippedDueToCassandraFail) {
            this.bothSuccess = bothSuccess;
            this.cassOnlySuccess = cassOnlySuccess;
            this.ybOnlySuccess = ybOnlySuccess;
            this.bothFailed = bothFailed;
            this.ybSkippedDueToCassandraFail = ybSkippedDueToCassandraFail;
        }
    }
}
