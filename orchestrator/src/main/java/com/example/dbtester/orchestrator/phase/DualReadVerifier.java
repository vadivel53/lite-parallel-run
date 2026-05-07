package com.example.dbtester.orchestrator.phase;

import com.example.dbtester.common.dto.OperationResult;
import com.example.dbtester.common.dto.ReadRequest;
import com.example.dbtester.common.dto.UserEvent;
import com.example.dbtester.orchestrator.client.RunnerClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.LongAdder;

/**
 * Reads from both clusters per phase rules and compares results.
 * Returns the result from the phase's "primary" cluster to the caller (so the test
 * traffic still behaves as production traffic), but updates comparison counters
 * regardless.
 *
 * Comparison semantics for reads that return rows:
 *   - MATCH       : same set of (userId, eventTime, eventType, payload) tuples.
 *   - MISMATCH    : same primary keys present, but at least one column differs.
 *   - MISSING_YB  : Cassandra returned rows that YB didn't.
 *   - MISSING_CASS: YB returned rows that Cassandra didn't.
 *   - BOTH_EMPTY  : neither returned rows; counted as match.
 *   - ONE_ERROR   : one side errored; comparison skipped, errored side counted.
 */
public final class DualReadVerifier {

    private static final Logger log = LoggerFactory.getLogger(DualReadVerifier.class);

    /** How many sample mismatches to retain for the final report. */
    private static final int SAMPLE_LIMIT = 50;

    private final RunnerClient cassandra;
    private final RunnerClient yugabyte;
    private final ExecutorService asyncReadExec;

    private final LongAdder match        = new LongAdder();
    private final LongAdder mismatch     = new LongAdder();
    private final LongAdder missingYb    = new LongAdder();
    private final LongAdder missingCass  = new LongAdder();
    private final LongAdder bothEmpty    = new LongAdder();
    private final LongAdder oneSideError = new LongAdder();

    private final ConcurrentLinkedQueue<MismatchSample> samples = new ConcurrentLinkedQueue<>();
    private final java.util.concurrent.atomic.AtomicInteger sampleCount =
            new java.util.concurrent.atomic.AtomicInteger();

    public DualReadVerifier(RunnerClient cassandra, RunnerClient yugabyte,
                            ExecutorService asyncReadExec) {
        this.cassandra = cassandra;
        this.yugabyte = yugabyte;
        this.asyncReadExec = asyncReadExec;
    }

    public OperationResult read(MigrationPhase phase, ReadRequest req) {
        // Determine primary/shadow for this phase.
        boolean primaryIsCass = phase.primaryRead() == MigrationPhase.Source.CASSANDRA;
        boolean compare       = phase.comparesReads();

        if (!compare) {
            // Single-side read.
            return primaryIsCass ? cassandra.read(req) : yugabyte.read(req);
        }

        // Issue both reads in parallel.
        CompletableFuture<OperationResult> cassF =
                CompletableFuture.supplyAsync(() -> cassandra.read(req), asyncReadExec);
        CompletableFuture<OperationResult> ybF =
                CompletableFuture.supplyAsync(() -> yugabyte.read(req), asyncReadExec);

        OperationResult cassResult, ybResult;
        try { cassResult = cassF.get(); } catch (Exception e) {
            cassResult = new OperationResult(OperationResult.Status.FAILED, 0L,
                    e.getClass().getSimpleName(), e.getMessage(), null);
        }
        try { ybResult = ybF.get(); } catch (Exception e) {
            ybResult = new OperationResult(OperationResult.Status.FAILED, 0L,
                    e.getClass().getSimpleName(), e.getMessage(), null);
        }

        compareAndRecord(req, cassResult, ybResult);

        return primaryIsCass ? cassResult : ybResult;
    }

    private void compareAndRecord(ReadRequest req, OperationResult cassResult, OperationResult ybResult) {
        boolean cassOk = isReadSuccess(cassResult);
        boolean ybOk   = isReadSuccess(ybResult);

        if (!cassOk || !ybOk) {
            oneSideError.increment();
            recordSample(req, cassResult, ybResult, "ONE_SIDE_ERROR");
            return;
        }

        List<UserEvent> cassRows = cassResult.getRows() == null ? List.of() : cassResult.getRows();
        List<UserEvent> ybRows   = ybResult.getRows()   == null ? List.of() : ybResult.getRows();

        if (cassRows.isEmpty() && ybRows.isEmpty()) {
            bothEmpty.increment();
            return;
        }

        // Index both sides by primary key (userId + eventTime).
        Map<String, UserEvent> cassByKey = new ConcurrentHashMap<>();
        Map<String, UserEvent> ybByKey   = new ConcurrentHashMap<>();
        for (UserEvent e : cassRows) cassByKey.put(pk(e), e);
        for (UserEvent e : ybRows)   ybByKey.put(pk(e),   e);

        Set<String> onlyCass = new HashSet<>(cassByKey.keySet()); onlyCass.removeAll(ybByKey.keySet());
        Set<String> onlyYb   = new HashSet<>(ybByKey.keySet());   onlyYb.removeAll(cassByKey.keySet());

        boolean anyValueMismatch = false;
        for (Map.Entry<String, UserEvent> e : cassByKey.entrySet()) {
            UserEvent y = ybByKey.get(e.getKey());
            if (y != null && !rowsEqual(e.getValue(), y)) { anyValueMismatch = true; break; }
        }

        if (!onlyCass.isEmpty()) {
            missingYb.increment();
            recordSample(req, cassResult, ybResult, "MISSING_FROM_YB:" + onlyCass.size());
        } else if (!onlyYb.isEmpty()) {
            missingCass.increment();
            recordSample(req, cassResult, ybResult, "MISSING_FROM_CASS:" + onlyYb.size());
        } else if (anyValueMismatch) {
            mismatch.increment();
            recordSample(req, cassResult, ybResult, "VALUE_MISMATCH");
        } else {
            match.increment();
        }
    }

    private static boolean isReadSuccess(OperationResult r) {
        return r.getStatus() == OperationResult.Status.SUCCESS
            || r.getStatus() == OperationResult.Status.NOT_FOUND;
    }

    private static String pk(UserEvent e) {
        return e.getUserId() + "|" + (e.getEventTime() == null ? "" : e.getEventTime().toString());
    }

    private static boolean rowsEqual(UserEvent a, UserEvent b) {
        return java.util.Objects.equals(a.getEventType(), b.getEventType())
            && java.util.Objects.equals(a.getPayload(), b.getPayload());
    }

    private void recordSample(ReadRequest req, OperationResult cass, OperationResult yb, String kind) {
        if (sampleCount.get() >= SAMPLE_LIMIT) return;
        if (sampleCount.incrementAndGet() > SAMPLE_LIMIT) return;
        samples.offer(new MismatchSample(
                kind,
                String.valueOf(req.getUserId()),
                req.isPointRead() ? String.valueOf(req.getEventTime()) : null,
                cass.getRows() == null ? 0 : cass.getRows().size(),
                yb.getRows() == null ? 0 : yb.getRows().size(),
                cass.getErrorClass(),
                yb.getErrorClass()));
    }

    public Snapshot snapshot() {
        return new Snapshot(
                match.sum(), mismatch.sum(),
                missingYb.sum(), missingCass.sum(),
                bothEmpty.sum(), oneSideError.sum(),
                new ArrayList<>(samples));
    }

    public static final class MismatchSample {
        public final String kind;
        public final String userId;
        public final String eventTime;
        public final int cassRowCount;
        public final int ybRowCount;
        public final String cassError;
        public final String ybError;

        public MismatchSample(String kind, String userId, String eventTime,
                              int cassRowCount, int ybRowCount,
                              String cassError, String ybError) {
            this.kind = kind;
            this.userId = userId;
            this.eventTime = eventTime;
            this.cassRowCount = cassRowCount;
            this.ybRowCount = ybRowCount;
            this.cassError = cassError;
            this.ybError = ybError;
        }
    }

    public static final class Snapshot {
        public final long match, mismatch, missingYb, missingCass, bothEmpty, oneSideError;
        public final List<MismatchSample> samples;

        public Snapshot(long match, long mismatch, long missingYb, long missingCass,
                        long bothEmpty, long oneSideError, List<MismatchSample> samples) {
            this.match = match;
            this.mismatch = mismatch;
            this.missingYb = missingYb;
            this.missingCass = missingCass;
            this.bothEmpty = bothEmpty;
            this.oneSideError = oneSideError;
            this.samples = samples;
        }

        public long total() { return match + mismatch + missingYb + missingCass + bothEmpty + oneSideError; }
    }
}
