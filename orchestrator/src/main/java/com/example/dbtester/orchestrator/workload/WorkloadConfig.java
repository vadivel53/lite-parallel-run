package com.example.dbtester.orchestrator.workload;

/**
 * Workload configuration. Built from environment variables in OrchestratorMain.
 * All knobs documented as the env var name -> field.
 *
 *  WL_THREADS          int    Worker threads issuing operations             (default 16)
 *  WL_TARGET_QPS       int    Cluster-wide target QPS (0 = unbounded)       (default 1000)
 *  WL_DURATION_SEC     long   Run duration; 0 = until WL_TOTAL_OPS reached  (default 60)
 *  WL_TOTAL_OPS        long   Stop after N ops; 0 = unbounded by count      (default 0)
 *  WL_KEYSPACE_SIZE    long   Number of distinct user_ids to generate       (default 100_000)
 *  WL_PAYLOAD_BYTES    int    Payload size for INSERT/UPDATE                (default 256)
 *  WL_SEED             long   PRNG seed for reproducibility                 (default 42)
 *
 *  Operation mix (must sum to 100):
 *  WL_PCT_INSERT          int  default 40
 *  WL_PCT_UPDATE          int  default 10
 *  WL_PCT_DELETE          int  default 5
 *  WL_PCT_READ_POINT      int  default 25
 *  WL_PCT_READ_PARTITION  int  default 15
 *  WL_PCT_READ_RANGE      int  default 5
 *
 *  WL_READ_LIMIT       int    LIMIT for partition/range reads               (default 100)
 *  WL_RANGE_HOURS      int    Range read width in hours                     (default 24)
 */
public final class WorkloadConfig {

    public final int threads;
    public final int targetQps;
    public final long durationSec;
    public final long totalOps;
    public final long keyspaceSize;
    public final int payloadBytes;
    public final long seed;

    public final int pctInsert;
    public final int pctUpdate;
    public final int pctDelete;
    public final int pctReadPoint;
    public final int pctReadPartition;
    public final int pctReadRange;

    public final int readLimit;
    public final int rangeHours;

    private WorkloadConfig(Builder b) {
        this.threads = b.threads;
        this.targetQps = b.targetQps;
        this.durationSec = b.durationSec;
        this.totalOps = b.totalOps;
        this.keyspaceSize = b.keyspaceSize;
        this.payloadBytes = b.payloadBytes;
        this.seed = b.seed;
        this.pctInsert = b.pctInsert;
        this.pctUpdate = b.pctUpdate;
        this.pctDelete = b.pctDelete;
        this.pctReadPoint = b.pctReadPoint;
        this.pctReadPartition = b.pctReadPartition;
        this.pctReadRange = b.pctReadRange;
        this.readLimit = b.readLimit;
        this.rangeHours = b.rangeHours;

        int sum = pctInsert + pctUpdate + pctDelete + pctReadPoint + pctReadPartition + pctReadRange;
        if (sum != 100) {
            throw new IllegalArgumentException("Operation-mix percentages must sum to 100, got " + sum);
        }
    }

    public static WorkloadConfig fromEnv() {
        return new Builder()
                .threads(intEnv("WL_THREADS", 16))
                .targetQps(intEnv("WL_TARGET_QPS", 1000))
                .durationSec(longEnv("WL_DURATION_SEC", 60L))
                .totalOps(longEnv("WL_TOTAL_OPS", 0L))
                .keyspaceSize(longEnv("WL_KEYSPACE_SIZE", 100_000L))
                .payloadBytes(intEnv("WL_PAYLOAD_BYTES", 256))
                .seed(longEnv("WL_SEED", 42L))
                .pctInsert(intEnv("WL_PCT_INSERT", 40))
                .pctUpdate(intEnv("WL_PCT_UPDATE", 10))
                .pctDelete(intEnv("WL_PCT_DELETE", 5))
                .pctReadPoint(intEnv("WL_PCT_READ_POINT", 25))
                .pctReadPartition(intEnv("WL_PCT_READ_PARTITION", 15))
                .pctReadRange(intEnv("WL_PCT_READ_RANGE", 5))
                .readLimit(intEnv("WL_READ_LIMIT", 100))
                .rangeHours(intEnv("WL_RANGE_HOURS", 24))
                .build();
    }

    private static int intEnv(String name, int def) {
        String v = System.getenv(name);
        if (v == null) v = System.getProperty(name);
        return (v == null || v.isBlank()) ? def : Integer.parseInt(v.trim());
    }

    private static long longEnv(String name, long def) {
        String v = System.getenv(name);
        if (v == null) v = System.getProperty(name);
        return (v == null || v.isBlank()) ? def : Long.parseLong(v.trim());
    }

    @Override public String toString() {
        return "WorkloadConfig{threads=" + threads + ", qps=" + targetQps
                + ", durSec=" + durationSec + ", totalOps=" + totalOps
                + ", keyspaceSize=" + keyspaceSize + ", payload=" + payloadBytes + "B"
                + ", mix=I" + pctInsert + "/U" + pctUpdate + "/D" + pctDelete
                + "/RP" + pctReadPoint + "/RA" + pctReadPartition + "/RR" + pctReadRange + "}";
    }

    public static final class Builder {
        private int threads = 16;
        private int targetQps = 1000;
        private long durationSec = 60L;
        private long totalOps = 0L;
        private long keyspaceSize = 100_000L;
        private int payloadBytes = 256;
        private long seed = 42L;
        private int pctInsert = 40, pctUpdate = 10, pctDelete = 5;
        private int pctReadPoint = 25, pctReadPartition = 15, pctReadRange = 5;
        private int readLimit = 100;
        private int rangeHours = 24;

        public Builder threads(int v) { this.threads = v; return this; }
        public Builder targetQps(int v) { this.targetQps = v; return this; }
        public Builder durationSec(long v) { this.durationSec = v; return this; }
        public Builder totalOps(long v) { this.totalOps = v; return this; }
        public Builder keyspaceSize(long v) { this.keyspaceSize = v; return this; }
        public Builder payloadBytes(int v) { this.payloadBytes = v; return this; }
        public Builder seed(long v) { this.seed = v; return this; }
        public Builder pctInsert(int v) { this.pctInsert = v; return this; }
        public Builder pctUpdate(int v) { this.pctUpdate = v; return this; }
        public Builder pctDelete(int v) { this.pctDelete = v; return this; }
        public Builder pctReadPoint(int v) { this.pctReadPoint = v; return this; }
        public Builder pctReadPartition(int v) { this.pctReadPartition = v; return this; }
        public Builder pctReadRange(int v) { this.pctReadRange = v; return this; }
        public Builder readLimit(int v) { this.readLimit = v; return this; }
        public Builder rangeHours(int v) { this.rangeHours = v; return this; }

        public WorkloadConfig build() { return new WorkloadConfig(this); }
    }
}
