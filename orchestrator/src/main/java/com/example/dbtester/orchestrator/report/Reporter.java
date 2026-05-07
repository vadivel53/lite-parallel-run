package com.example.dbtester.orchestrator.report;

import com.example.dbtester.common.config.JsonMapper;
import com.example.dbtester.common.metrics.MetricsRegistry;
import com.example.dbtester.common.metrics.OperationMetrics;
import com.example.dbtester.common.metrics.OperationType;
import com.example.dbtester.orchestrator.client.RunnerClient;
import com.example.dbtester.orchestrator.phase.DualReadVerifier;
import com.example.dbtester.orchestrator.phase.DualWriteCoordinator;
import com.example.dbtester.orchestrator.phase.MigrationPhase;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Aggregates and emits all metrics. Produces:
 *   - {dir}/metrics.csv     : per-tick per-cluster per-op time-series (appended each tick)
 *   - {dir}/divergence.csv  : per-tick dual-write/dual-read divergence (appended each tick)
 *   - {dir}/summary.json    : final consolidated report (overwritten on close)
 *   - Console: human-readable summary on close
 */
public final class Reporter {

    private static final Logger log = LoggerFactory.getLogger(Reporter.class);
    private static final ObjectMapper MAPPER = JsonMapper.get();

    private final Path outputDir;
    private final Path metricsCsv;
    private final Path divergenceCsv;
    private final Path summaryJson;

    private final RunnerClient cassandra;
    private final RunnerClient yugabyte;
    private final DualWriteCoordinator writeCoord;
    private final DualReadVerifier readVerifier;

    private boolean csvHeadersWritten = false;
    private boolean divergenceHeaderWritten = false;

    public Reporter(Path outputDir,
                    RunnerClient cassandra, RunnerClient yugabyte,
                    DualWriteCoordinator writeCoord, DualReadVerifier readVerifier) {
        this.outputDir = outputDir;
        this.metricsCsv = outputDir.resolve("metrics.csv");
        this.divergenceCsv = outputDir.resolve("divergence.csv");
        this.summaryJson = outputDir.resolve("summary.json");
        this.cassandra = cassandra;
        this.yugabyte = yugabyte;
        this.writeCoord = writeCoord;
        this.readVerifier = readVerifier;
    }

    public void init() throws IOException {
        Files.createDirectories(outputDir);
    }

    /** Append one tick of CSV rows. Called from a periodic scheduler (every N seconds). */
    public synchronized void emitTick(MigrationPhase phase, long opsIssued) {
        Instant now = Instant.now();
        String ts = DateTimeFormatter.ISO_INSTANT.format(now);

        MetricsRegistry.RegistrySnapshot cs = cassandra == null ? null : cassandra.fetchMetrics();
        MetricsRegistry.RegistrySnapshot ys = yugabyte == null ? null : yugabyte.fetchMetrics();

        try {
            appendMetricsCsv(ts, phase, cs, ys);
            appendDivergenceCsv(ts, phase, opsIssued);
        } catch (IOException e) {
            log.warn("CSV emit failed: {}", e.toString());
        }

        // Console one-liner per tick for live visibility.
        log.info("[tick] phase={} ops={} cass={} yb={} dwBoth={}/cassOnly={}/ybOnly={}/bothFail={} drMatch={}/mismatch={}/missYb={}/missCass={}",
                phase, opsIssued,
                cs == null ? "?" : summarize(cs),
                ys == null ? "?" : summarize(ys),
                writeCoord == null ? 0 : writeCoord.snapshot().bothSuccess,
                writeCoord == null ? 0 : writeCoord.snapshot().cassOnlySuccess,
                writeCoord == null ? 0 : writeCoord.snapshot().ybOnlySuccess,
                writeCoord == null ? 0 : writeCoord.snapshot().bothFailed,
                readVerifier == null ? 0 : readVerifier.snapshot().match,
                readVerifier == null ? 0 : readVerifier.snapshot().mismatch,
                readVerifier == null ? 0 : readVerifier.snapshot().missingYb,
                readVerifier == null ? 0 : readVerifier.snapshot().missingCass);
    }

    private String summarize(MetricsRegistry.RegistrySnapshot s) {
        long ok = 0, err = 0;
        for (OperationMetrics.Snapshot op : s.getPerOpSnapshots().values()) {
            ok += op.getSuccess();
            err += op.getFailure() + op.getTimeout() + op.getUnavailable();
        }
        return "ok=" + ok + " err=" + err + " upNodes=" + s.getUpNodes() + "/" + s.getKnownNodes();
    }

    private void appendMetricsCsv(String ts, MigrationPhase phase,
                                  MetricsRegistry.RegistrySnapshot cs,
                                  MetricsRegistry.RegistrySnapshot ys) throws IOException {
        if (!csvHeadersWritten) {
            String header = String.join(",",
                    "timestamp","phase","cluster","operation",
                    "success","failure","timeout","unavailable","notFound","totalOps","errorRate",
                    "minMs","meanMs","p50Ms","p95Ms","p99Ms","p999Ms","maxMs",
                    "knownNodes","upNodes","heapUsedMb") + "\n";
            Files.write(metricsCsv, header.getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            csvHeadersWritten = true;
        }

        StringBuilder sb = new StringBuilder();
        if (cs != null) appendClusterRows(sb, ts, phase, cs);
        if (ys != null) appendClusterRows(sb, ts, phase, ys);
        if (sb.length() > 0) {
            Files.write(metricsCsv, sb.toString().getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
    }

    private void appendClusterRows(StringBuilder sb, String ts, MigrationPhase phase,
                                   MetricsRegistry.RegistrySnapshot snap) {
        long heapMb = snap.getHeapUsedBytes() / (1024 * 1024);
        for (Map.Entry<OperationType, OperationMetrics.Snapshot> e : snap.getPerOpSnapshots().entrySet()) {
            OperationMetrics.Snapshot op = e.getValue();
            if (op.getTotalOps() == 0) continue; // skip unused ops to keep CSV light
            sb.append(ts).append(',')
              .append(phase).append(',')
              .append(snap.getClusterLabel()).append(',')
              .append(e.getKey()).append(',')
              .append(op.getSuccess()).append(',')
              .append(op.getFailure()).append(',')
              .append(op.getTimeout()).append(',')
              .append(op.getUnavailable()).append(',')
              .append(op.getNotFound()).append(',')
              .append(op.getTotalOps()).append(',')
              .append(String.format("%.4f", op.getErrorRate())).append(',')
              .append(nsToMs(op.getMinNanos())).append(',')
              .append(nsToMs(op.getMeanNanos())).append(',')
              .append(nsToMs(op.getP50Nanos())).append(',')
              .append(nsToMs(op.getP95Nanos())).append(',')
              .append(nsToMs(op.getP99Nanos())).append(',')
              .append(nsToMs(op.getP999Nanos())).append(',')
              .append(nsToMs(op.getMaxNanos())).append(',')
              .append(snap.getKnownNodes()).append(',')
              .append(snap.getUpNodes()).append(',')
              .append(heapMb).append('\n');
        }
    }

    private void appendDivergenceCsv(String ts, MigrationPhase phase, long opsIssued) throws IOException {
        if (!divergenceHeaderWritten) {
            String header = String.join(",",
                    "timestamp","phase","opsIssued",
                    "dw_bothSuccess","dw_cassOnlySuccess","dw_ybOnlySuccess","dw_bothFailed",
                    "dr_match","dr_mismatch","dr_missingYb","dr_missingCass","dr_bothEmpty","dr_oneSideError")
                    + "\n";
            Files.write(divergenceCsv, header.getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            divergenceHeaderWritten = true;
        }
        DualWriteCoordinator.Snapshot dw = writeCoord == null
                ? new DualWriteCoordinator.Snapshot(0,0,0,0,0) : writeCoord.snapshot();
        DualReadVerifier.Snapshot dr = readVerifier == null
                ? new DualReadVerifier.Snapshot(0,0,0,0,0,0,java.util.List.of()) : readVerifier.snapshot();

        String row = String.join(",",
                ts, phase.toString(), Long.toString(opsIssued),
                Long.toString(dw.bothSuccess), Long.toString(dw.cassOnlySuccess),
                Long.toString(dw.ybOnlySuccess), Long.toString(dw.bothFailed),
                Long.toString(dr.match), Long.toString(dr.mismatch),
                Long.toString(dr.missingYb), Long.toString(dr.missingCass),
                Long.toString(dr.bothEmpty), Long.toString(dr.oneSideError)
        ) + "\n";
        Files.write(divergenceCsv, row.getBytes(StandardCharsets.UTF_8),
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    /** Final summary report — call once at end of run. */
    public synchronized void emitFinalSummary(MigrationPhase finalPhase, long opsIssued) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("generatedAt", Instant.now().toString());
        root.put("finalPhase", finalPhase.toString());
        root.put("totalOpsIssued", opsIssued);

        if (cassandra != null) {
            MetricsRegistry.RegistrySnapshot cs = cassandra.fetchMetrics();
            if (cs != null) root.put("cassandra", cs);
        }
        if (yugabyte != null) {
            MetricsRegistry.RegistrySnapshot ys = yugabyte.fetchMetrics();
            if (ys != null) root.put("yugabyte", ys);
        }
        if (writeCoord != null)   root.put("dualWriteSummary", writeCoord.snapshot());
        if (readVerifier != null) root.put("dualReadSummary", readVerifier.snapshot());

        try {
            Files.write(summaryJson,
                    MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(root),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            log.warn("summary.json write failed: {}", e.toString());
        }

        printConsoleSummary(finalPhase, opsIssued);
    }

    private void printConsoleSummary(MigrationPhase finalPhase, long opsIssued) {
        StringBuilder b = new StringBuilder();
        b.append("\n=========================================================================\n");
        b.append(" FINAL SUMMARY — phase=").append(finalPhase)
                .append(", opsIssued=").append(opsIssued).append('\n');
        b.append("=========================================================================\n");

        if (cassandra != null) appendClusterSummary(b, "CASSANDRA", cassandra.fetchMetrics());
        if (yugabyte != null)  appendClusterSummary(b, "YUGABYTE",  yugabyte.fetchMetrics());

        if (writeCoord != null) {
            DualWriteCoordinator.Snapshot dw = writeCoord.snapshot();
            b.append("\n--- DUAL-WRITE DIVERGENCE ---\n");
            b.append(String.format(" both-success         : %d%n", dw.bothSuccess));
            b.append(String.format(" cassandra-only-success: %d  (YB write failed -> data drift!)%n",
                    dw.cassOnlySuccess));
            b.append(String.format(" yb-only-success      : %d  (Cassandra failed; per SoT, request failed)%n",
                    dw.ybOnlySuccess));
            b.append(String.format(" both-failed          : %d%n", dw.bothFailed));
        }
        if (readVerifier != null) {
            DualReadVerifier.Snapshot dr = readVerifier.snapshot();
            b.append("\n--- DUAL-READ COMPARISON ---\n");
            b.append(String.format(" match                : %d%n", dr.match));
            b.append(String.format(" mismatch (vals)      : %d%n", dr.mismatch));
            b.append(String.format(" missing in YB        : %d%n", dr.missingYb));
            b.append(String.format(" missing in Cassandra : %d%n", dr.missingCass));
            b.append(String.format(" both empty           : %d%n", dr.bothEmpty));
            b.append(String.format(" one side errored     : %d%n", dr.oneSideError));
            if (!dr.samples.isEmpty()) {
                b.append("\n Sample mismatches (first ").append(dr.samples.size()).append("):\n");
                int i = 0;
                for (DualReadVerifier.MismatchSample s : dr.samples) {
                    if (i++ >= 10) break; // console-only cap; full list in summary.json
                    b.append("  ").append(s.kind)
                     .append(" user=").append(s.userId)
                     .append(s.eventTime == null ? "" : " et=" + s.eventTime)
                     .append(" cassRows=").append(s.cassRowCount)
                     .append(" ybRows=").append(s.ybRowCount);
                    if (s.cassError != null) b.append(" cassErr=").append(s.cassError);
                    if (s.ybError != null) b.append(" ybErr=").append(s.ybError);
                    b.append('\n');
                }
            }
        }

        b.append("\nReports written to: ").append(outputDir.toAbsolutePath()).append('\n');
        b.append("=========================================================================\n");
        System.out.println(b);
    }

    private void appendClusterSummary(StringBuilder b, String label,
                                      MetricsRegistry.RegistrySnapshot snap) {
        b.append("\n--- ").append(label).append(" ---\n");
        if (snap == null) { b.append(" (no metrics available)\n"); return; }
        b.append(String.format(" cluster=%s nodes=%d/%d heap=%dMB%n",
                snap.getClusterLabel(), snap.getUpNodes(), snap.getKnownNodes(),
                snap.getHeapUsedBytes() / (1024 * 1024)));
        b.append(String.format(" %-18s %10s %10s %10s %10s %10s %10s%n",
                "operation", "total", "success", "errors", "p50ms", "p95ms", "p99ms"));
        for (Map.Entry<OperationType, OperationMetrics.Snapshot> e : snap.getPerOpSnapshots().entrySet()) {
            OperationMetrics.Snapshot op = e.getValue();
            if (op.getTotalOps() == 0) continue;
            long errors = op.getFailure() + op.getTimeout() + op.getUnavailable();
            b.append(String.format(" %-18s %10d %10d %10d %10d %10d %10d%n",
                    e.getKey(),
                    op.getTotalOps(), op.getSuccess(), errors,
                    nsToMs(op.getP50Nanos()), nsToMs(op.getP95Nanos()), nsToMs(op.getP99Nanos())));
        }
    }

    private static long nsToMs(long ns) {
        if (ns < 0) return 0;
        return ns / 1_000_000L;
    }
}
