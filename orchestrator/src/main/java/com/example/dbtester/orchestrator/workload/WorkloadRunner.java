package com.example.dbtester.orchestrator.workload;

import com.example.dbtester.common.dto.DeleteRequest;
import com.example.dbtester.common.dto.OperationResult;
import com.example.dbtester.common.dto.ReadRequest;
import com.example.dbtester.common.dto.UserEvent;
import com.example.dbtester.orchestrator.phase.DualReadVerifier;
import com.example.dbtester.orchestrator.phase.DualWriteCoordinator;
import com.example.dbtester.orchestrator.phase.MigrationPhase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Multi-threaded workload runner. For each tick, picks an operation per the configured mix
 * and routes it through the dual-write coordinator (for writes) or dual-read verifier
 * (for reads), respecting the current phase.
 *
 * Termination: whichever happens first — duration elapsed, total ops reached, or stop() called.
 */
public final class WorkloadRunner {

    private static final Logger log = LoggerFactory.getLogger(WorkloadRunner.class);

    private final WorkloadConfig cfg;
    private final DataGenerator data;
    private final DualWriteCoordinator writeCoord;
    private final DualReadVerifier readVerifier;
    private final SimpleRateLimiter limiter;

    private final AtomicLong opsIssued = new AtomicLong();
    private volatile boolean stop = false;
    private volatile MigrationPhase phase;

    public WorkloadRunner(WorkloadConfig cfg,
                          DualWriteCoordinator writeCoord,
                          DualReadVerifier readVerifier,
                          MigrationPhase initialPhase) {
        this.cfg = cfg;
        this.data = new DataGenerator(cfg);
        this.writeCoord = writeCoord;
        this.readVerifier = readVerifier;
        this.limiter = new SimpleRateLimiter(cfg.targetQps);
        this.phase = initialPhase;
    }

    public void setPhase(MigrationPhase newPhase) {
        log.info("Workload phase transition: {} -> {}", this.phase, newPhase);
        this.phase = newPhase;
    }

    public long opsIssued() { return opsIssued.get(); }

    public void stop() { this.stop = true; }

    /** Run until duration/totalOps/stop. Blocks the calling thread. */
    public void run() throws InterruptedException {
        log.info("Starting workload: {}, phase={}", cfg, phase);

        long deadlineNanos = cfg.durationSec > 0
                ? System.nanoTime() + cfg.durationSec * 1_000_000_000L
                : Long.MAX_VALUE;

        ExecutorService pool = Executors.newFixedThreadPool(cfg.threads, r -> {
            Thread t = new Thread(r);
            t.setName("workload-" + t.getId());
            t.setDaemon(false);
            return t;
        });

        CountDownLatch done = new CountDownLatch(cfg.threads);
        for (int i = 0; i < cfg.threads; i++) {
            pool.submit(() -> {
                try {
                    runWorkerLoop(deadlineNanos);
                } catch (Throwable t) {
                    log.error("Worker crashed", t);
                } finally {
                    done.countDown();
                }
            });
        }

        done.await();
        pool.shutdown();
        if (!pool.awaitTermination(30, TimeUnit.SECONDS)) {
            pool.shutdownNow();
        }
        log.info("Workload finished. opsIssued={}", opsIssued.get());
    }

    private void runWorkerLoop(long deadlineNanos) {
        while (!stop) {
            if (System.nanoTime() >= deadlineNanos) return;
            if (cfg.totalOps > 0 && opsIssued.get() >= cfg.totalOps) return;

            limiter.acquire();
            opsIssued.incrementAndGet();

            try {
                executeOneOp();
            } catch (Throwable t) {
                log.warn("op failed unexpectedly: {}", t.toString());
            }
        }
    }

    private void executeOneOp() {
        int roll = ThreadLocalRandom.current().nextInt(100);
        int cum = 0;

        cum += cfg.pctInsert;
        if (roll < cum) { doInsert(); return; }
        cum += cfg.pctUpdate;
        if (roll < cum) { doUpdate(); return; }
        cum += cfg.pctDelete;
        if (roll < cum) { doDelete(); return; }
        cum += cfg.pctReadPoint;
        if (roll < cum) { doReadPoint(); return; }
        cum += cfg.pctReadPartition;
        if (roll < cum) { doReadPartition(); return; }
        // remainder = pctReadRange
        doReadRange();
    }

    private void doInsert() {
        UserEvent e = data.newInsertEvent();
        OperationResult r = writeCoord.insert(phase, e);
        // result's metrics already recorded inside the runner JVM; we only need to handle SoT failure.
        if (r.getStatus() != OperationResult.Status.SUCCESS) {
            // Cassandra failure -> request fails, per source-of-truth rule.
            // The orchestrator does not retry here; metrics on the runner side already capture it.
        }
    }

    private void doUpdate() {
        UserEvent e = data.newUpdateEvent();
        writeCoord.update(phase, e);
    }

    private void doDelete() {
        UUID userId = data.randomKnownUserId();
        // Delete the most recent slice; pick eventTime within the last hour.
        Instant et = Instant.now().minusSeconds(ThreadLocalRandom.current().nextInt(3600));
        writeCoord.delete(phase, new DeleteRequest(userId, et));
    }

    private void doReadPoint() {
        // Point reads usually MISS unless we happen to hit a real (user_id, eventTime) tuple.
        // To make these meaningful, we read on (userId, "now-rounded-to-hour") which is unlikely
        // to match — but the orchestrator's job is to verify cross-cluster consistency, and a
        // both-empty result is still a valid match. For real coverage, partition reads are
        // dominant in the default mix.
        UUID userId = data.randomKnownUserId();
        Instant et = Instant.now().minusSeconds(ThreadLocalRandom.current().nextInt(3600))
                .truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
        readVerifier.read(phase, ReadRequest.point(userId, et));
    }

    private void doReadPartition() {
        UUID userId = data.randomKnownUserId();
        readVerifier.read(phase, ReadRequest.partition(userId, cfg.readLimit));
    }

    private void doReadRange() {
        UUID userId = data.randomKnownUserId();
        Instant to = Instant.now();
        Instant from = to.minusSeconds(cfg.rangeHours * 3600L);
        readVerifier.read(phase, ReadRequest.range(userId, from, to, cfg.readLimit));
    }
}
