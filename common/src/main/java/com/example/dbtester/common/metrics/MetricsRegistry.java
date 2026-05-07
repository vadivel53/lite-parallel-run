package com.example.dbtester.common.metrics;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Registry of metrics for one runner (Cassandra or Yugabyte JVM).
 * Aggregates per-operation metrics + JVM/driver snapshots.
 *
 * Thread-safe.
 */
public final class MetricsRegistry {

    private final String clusterLabel;
    private final Map<OperationType, OperationMetrics> perOp = new ConcurrentHashMap<>();
    private final Instant startedAt = Instant.now();

    // Driver pool / cluster diagnostic gauges (updated by the runner periodically).
    private volatile long inFlightRequests = 0;
    private volatile long openConnections = 0;
    private volatile long knownNodes = 0;
    private volatile long upNodes = 0;

    public MetricsRegistry(String clusterLabel) {
        this.clusterLabel = clusterLabel;
        for (OperationType t : OperationType.values()) {
            perOp.put(t, new OperationMetrics());
        }
    }

    public OperationMetrics forOp(OperationType type) {
        return perOp.get(type);
    }

    public void updateGauges(long inFlight, long openConn, long known, long up) {
        this.inFlightRequests = inFlight;
        this.openConnections = openConn;
        this.knownNodes = known;
        this.upNodes = up;
    }

    public RegistrySnapshot snapshot() {
        Map<OperationType, OperationMetrics.Snapshot> ops = new EnumMap<>(OperationType.class);
        perOp.forEach((k, v) -> ops.put(k, v.snapshot(true)));

        Runtime rt = Runtime.getRuntime();
        long heapUsed = rt.totalMemory() - rt.freeMemory();

        return new RegistrySnapshot(
                clusterLabel,
                startedAt,
                Instant.now(),
                ops,
                inFlightRequests,
                openConnections,
                knownNodes,
                upNodes,
                heapUsed,
                rt.totalMemory(),
                rt.maxMemory()
        );
    }

    /** Wire-format snapshot returned over HTTP. */
    public static final class RegistrySnapshot {
        private final String clusterLabel;
        private final Instant startedAt;
        private final Instant capturedAt;
        private final Map<OperationType, OperationMetrics.Snapshot> perOpSnapshots;
        private final long inFlightRequests;
        private final long openConnections;
        private final long knownNodes;
        private final long upNodes;
        private final long heapUsedBytes;
        private final long heapTotalBytes;
        private final long heapMaxBytes;

        @JsonCreator
        public RegistrySnapshot(
                @JsonProperty("clusterLabel") String clusterLabel,
                @JsonProperty("startedAt") Instant startedAt,
                @JsonProperty("capturedAt") Instant capturedAt,
                @JsonProperty("perOpSnapshots") Map<OperationType, OperationMetrics.Snapshot> perOpSnapshots,
                @JsonProperty("inFlightRequests") long inFlightRequests,
                @JsonProperty("openConnections") long openConnections,
                @JsonProperty("knownNodes") long knownNodes,
                @JsonProperty("upNodes") long upNodes,
                @JsonProperty("heapUsedBytes") long heapUsedBytes,
                @JsonProperty("heapTotalBytes") long heapTotalBytes,
                @JsonProperty("heapMaxBytes") long heapMaxBytes) {
            this.clusterLabel = clusterLabel;
            this.startedAt = startedAt;
            this.capturedAt = capturedAt;
            this.perOpSnapshots = perOpSnapshots == null ? new HashMap<>() : perOpSnapshots;
            this.inFlightRequests = inFlightRequests;
            this.openConnections = openConnections;
            this.knownNodes = knownNodes;
            this.upNodes = upNodes;
            this.heapUsedBytes = heapUsedBytes;
            this.heapTotalBytes = heapTotalBytes;
            this.heapMaxBytes = heapMaxBytes;
        }

        public String getClusterLabel() { return clusterLabel; }
        public Instant getStartedAt() { return startedAt; }
        public Instant getCapturedAt() { return capturedAt; }
        public Map<OperationType, OperationMetrics.Snapshot> getPerOpSnapshots() { return perOpSnapshots; }
        public long getInFlightRequests() { return inFlightRequests; }
        public long getOpenConnections() { return openConnections; }
        public long getKnownNodes() { return knownNodes; }
        public long getUpNodes() { return upNodes; }
        public long getHeapUsedBytes() { return heapUsedBytes; }
        public long getHeapTotalBytes() { return heapTotalBytes; }
        public long getHeapMaxBytes() { return heapMaxBytes; }
    }
}
