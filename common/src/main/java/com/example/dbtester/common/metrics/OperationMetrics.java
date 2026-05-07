package com.example.dbtester.common.metrics;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Captures latency + counters for one (cluster, operation) bucket.
 * Uses HdrHistogram for accurate percentile reporting under high concurrency.
 *
 * Histogram range: 1 microsecond .. 60 seconds, 3 significant digits.
 * That's enough to capture everything from cache hits to DC-failover timeouts.
 */
public final class OperationMetrics {

    private static final long HIGHEST_TRACKABLE_NANOS = 60L * 1_000_000_000L; // 60s
    private static final int  NUMBER_OF_SIGNIFICANT_VALUE_DIGITS = 3;

    private final Recorder latencyRecorder =
            new Recorder(HIGHEST_TRACKABLE_NANOS, NUMBER_OF_SIGNIFICANT_VALUE_DIGITS);

    /** Running cumulative histogram for since-start reporting. Updated under lock at each snapshot. */
    private final Histogram cumulative =
            new Histogram(HIGHEST_TRACKABLE_NANOS, NUMBER_OF_SIGNIFICANT_VALUE_DIGITS);
    private final Object cumulativeLock = new Object();
    private Histogram intervalScratch; // reused across snapshot calls to avoid GC pressure

    private final LongAdder success    = new LongAdder();
    private final LongAdder failure    = new LongAdder();
    private final LongAdder timeout    = new LongAdder();
    private final LongAdder unavailable= new LongAdder();
    private final LongAdder notFound   = new LongAdder();

    private final Map<String, LongAdder> errorClassBreakdown = new ConcurrentHashMap<>();

    public void recordSuccess(long latencyNanos) {
        success.increment();
        recordLatency(latencyNanos);
    }

    public void recordNotFound(long latencyNanos) {
        notFound.increment();
        recordLatency(latencyNanos);
    }

    public void recordTimeout(long latencyNanos, String errorClass) {
        timeout.increment();
        bumpErrorClass(errorClass);
        recordLatency(latencyNanos);
    }

    public void recordUnavailable(long latencyNanos, String errorClass) {
        unavailable.increment();
        bumpErrorClass(errorClass);
        recordLatency(latencyNanos);
    }

    public void recordFailure(long latencyNanos, String errorClass) {
        failure.increment();
        bumpErrorClass(errorClass);
        recordLatency(latencyNanos);
    }

    private void recordLatency(long latencyNanos) {
        if (latencyNanos < 0) latencyNanos = 0;
        if (latencyNanos > HIGHEST_TRACKABLE_NANOS) latencyNanos = HIGHEST_TRACKABLE_NANOS;
        latencyRecorder.recordValue(latencyNanos);
    }

    private void bumpErrorClass(String cls) {
        if (cls == null) cls = "Unknown";
        errorClassBreakdown.computeIfAbsent(cls, k -> new LongAdder()).increment();
    }

    /**
     * Snapshots the recorder. Always merges the interval into the running cumulative histogram,
     * then returns a copy of the cumulative view. The `cumulativeOnly` parameter is retained for
     * API stability but always reads cumulative since-start values now (the recorder must be
     * drained regardless to avoid losing samples).
     */
    public Snapshot snapshot(boolean cumulativeOnly) {
        Histogram h;
        synchronized (cumulativeLock) {
            // getIntervalHistogram resets the recorder; capture and merge into cumulative.
            intervalScratch = latencyRecorder.getIntervalHistogram(intervalScratch);
            this.cumulative.add(intervalScratch);
            h = this.cumulative.copy();
        }

        Map<String, Long> errors = new java.util.HashMap<>();
        errorClassBreakdown.forEach((k, v) -> errors.put(k, v.sum()));

        long count = h.getTotalCount();
        long min   = count == 0 ? 0L : h.getMinValue();
        long mean  = count == 0 ? 0L : (long) h.getMean();
        long p50   = count == 0 ? 0L : h.getValueAtPercentile(50.0);
        long p95   = count == 0 ? 0L : h.getValueAtPercentile(95.0);
        long p99   = count == 0 ? 0L : h.getValueAtPercentile(99.0);
        long p999  = count == 0 ? 0L : h.getValueAtPercentile(99.9);
        long max   = count == 0 ? 0L : h.getMaxValue();

        return new Snapshot(
                success.sum(),
                failure.sum(),
                timeout.sum(),
                unavailable.sum(),
                notFound.sum(),
                count,
                min, mean, p50, p95, p99, p999, max,
                errors
        );
    }

    /** Immutable snapshot of metrics at a point in time. JSON-serializable for transport. */
    public static final class Snapshot {
        private final long success, failure, timeout, unavailable, notFound;
        private final long latencySamples;
        private final long minNanos, meanNanos, p50Nanos, p95Nanos, p99Nanos, p999Nanos, maxNanos;
        private final Map<String, Long> errorClassBreakdown;

        @JsonCreator
        public Snapshot(
                @JsonProperty("success") long success,
                @JsonProperty("failure") long failure,
                @JsonProperty("timeout") long timeout,
                @JsonProperty("unavailable") long unavailable,
                @JsonProperty("notFound") long notFound,
                @JsonProperty("latencySamples") long latencySamples,
                @JsonProperty("minNanos") long minNanos,
                @JsonProperty("meanNanos") long meanNanos,
                @JsonProperty("p50Nanos") long p50Nanos,
                @JsonProperty("p95Nanos") long p95Nanos,
                @JsonProperty("p99Nanos") long p99Nanos,
                @JsonProperty("p999Nanos") long p999Nanos,
                @JsonProperty("maxNanos") long maxNanos,
                @JsonProperty("errorClassBreakdown") Map<String, Long> errorClassBreakdown) {
            this.success = success;
            this.failure = failure;
            this.timeout = timeout;
            this.unavailable = unavailable;
            this.notFound = notFound;
            this.latencySamples = latencySamples;
            this.minNanos = minNanos;
            this.meanNanos = meanNanos;
            this.p50Nanos = p50Nanos;
            this.p95Nanos = p95Nanos;
            this.p99Nanos = p99Nanos;
            this.p999Nanos = p999Nanos;
            this.maxNanos = maxNanos;
            this.errorClassBreakdown = errorClassBreakdown == null ? Map.of() : errorClassBreakdown;
        }

        public long getSuccess() { return success; }
        public long getFailure() { return failure; }
        public long getTimeout() { return timeout; }
        public long getUnavailable() { return unavailable; }
        public long getNotFound() { return notFound; }
        public long getLatencySamples() { return latencySamples; }
        public long getMinNanos() { return minNanos; }
        public long getMeanNanos() { return meanNanos; }
        public long getP50Nanos() { return p50Nanos; }
        public long getP95Nanos() { return p95Nanos; }
        public long getP99Nanos() { return p99Nanos; }
        public long getP999Nanos() { return p999Nanos; }
        public long getMaxNanos() { return maxNanos; }
        public Map<String, Long> getErrorClassBreakdown() { return errorClassBreakdown; }

        public long getTotalOps() { return success + failure + timeout + unavailable + notFound; }
        public double getErrorRate() {
            long total = getTotalOps();
            return total == 0 ? 0.0 : (double) (failure + timeout + unavailable) / total;
        }
    }
}
