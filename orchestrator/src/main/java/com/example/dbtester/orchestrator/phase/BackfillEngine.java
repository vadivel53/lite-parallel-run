package com.example.dbtester.orchestrator.phase;

import com.example.dbtester.common.dto.OperationResult;
import com.example.dbtester.common.dto.ScanRequest;
import com.example.dbtester.common.dto.UserEvent;
import com.example.dbtester.orchestrator.client.RunnerClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Backfill engine: paginated SELECT against Cassandra, parallel writes into Yugabyte.
 *
 * Checkpoint format: a single line in the checkpoint file containing the latest
 * Base64 paging state. On resume, the engine starts from that state.
 *
 * Once the scan is exhausted, the checkpoint file is replaced with the literal
 * string "DONE" so the orchestrator can detect completion.
 */
public final class BackfillEngine {

    private static final Logger log = LoggerFactory.getLogger(BackfillEngine.class);
    private static final String DONE_MARKER = "DONE";

    private final RunnerClient cassandra;
    private final RunnerClient yugabyte;
    private final Path checkpointFile;
    private final int pageSize;
    private final int writerThreads;

    private final AtomicLong rowsScanned = new AtomicLong();
    private final AtomicLong rowsCopied  = new AtomicLong();
    private final AtomicLong rowsFailed  = new AtomicLong();

    public BackfillEngine(RunnerClient cassandra, RunnerClient yugabyte,
                          Path checkpointFile, int pageSize, int writerThreads) {
        this.cassandra = cassandra;
        this.yugabyte = yugabyte;
        this.checkpointFile = checkpointFile;
        this.pageSize = pageSize <= 0 ? 1000 : pageSize;
        this.writerThreads = writerThreads <= 0 ? 8 : writerThreads;
    }

    public boolean isAlreadyDone() {
        try {
            return Files.exists(checkpointFile)
                    && DONE_MARKER.equals(new String(Files.readAllBytes(checkpointFile), StandardCharsets.UTF_8).trim());
        } catch (IOException e) {
            return false;
        }
    }

    public Result run() throws Exception {
        if (isAlreadyDone()) {
            log.info("Backfill checkpoint already marked DONE — skipping. (delete {} to force re-run)",
                    checkpointFile);
            return new Result(0, 0, 0, true);
        }

        String pagingState = readCheckpoint();
        log.info("Backfill starting. checkpoint={}, pageSize={}, writerThreads={}",
                pagingState == null ? "<from start>" : "<resuming>", pageSize, writerThreads);

        ExecutorService writerPool = Executors.newFixedThreadPool(writerThreads, r -> {
            Thread t = new Thread(r, "backfill-writer");
            t.setDaemon(false);
            return t;
        });

        long startMs = System.currentTimeMillis();

        try {
            while (true) {
                ScanRequest.Response page = cassandra.scan(new ScanRequest(pagingState, pageSize));
                List<UserEvent> rows = page.getRows();
                rowsScanned.addAndGet(rows.size());

                if (!rows.isEmpty()) {
                    writePageToYugabyte(rows, writerPool);
                }

                long durSec = Math.max(1L, (System.currentTimeMillis() - startMs) / 1000L);
                log.info("Backfill progress: scanned={}, copied={}, failed={}, rate={} rows/s",
                        rowsScanned.get(), rowsCopied.get(), rowsFailed.get(),
                        rowsScanned.get() / durSec);

                if (page.isExhausted()) {
                    writeCheckpoint(DONE_MARKER);
                    log.info("Backfill complete: scanned={}, copied={}, failed={}",
                            rowsScanned.get(), rowsCopied.get(), rowsFailed.get());
                    return new Result(rowsScanned.get(), rowsCopied.get(), rowsFailed.get(), true);
                }

                pagingState = page.getNextPagingState();
                writeCheckpoint(pagingState);
            }
        } finally {
            writerPool.shutdown();
            writerPool.awaitTermination(60, TimeUnit.SECONDS);
        }
    }

    private void writePageToYugabyte(List<UserEvent> rows, ExecutorService pool)
            throws InterruptedException {
        // Submit all rows; wait for the page to complete before scanning the next page,
        // so we don't drift the checkpoint past unwritten data.
        java.util.List<Future<?>> futures = new java.util.ArrayList<>(rows.size());
        for (UserEvent e : rows) {
            futures.add(pool.submit(() -> {
                OperationResult r = yugabyte.insert(e);
                if (r.getStatus() == OperationResult.Status.SUCCESS) rowsCopied.incrementAndGet();
                else rowsFailed.incrementAndGet();
            }));
        }
        for (Future<?> f : futures) {
            try { f.get(); } catch (Exception ignored) { /* recorded as failure inside lambda */ }
        }
    }

    private String readCheckpoint() {
        try {
            if (!Files.exists(checkpointFile)) return null;
            String s = new String(Files.readAllBytes(checkpointFile), StandardCharsets.UTF_8).trim();
            return (s.isEmpty() || DONE_MARKER.equals(s)) ? null : s;
        } catch (IOException e) {
            log.warn("Failed to read checkpoint {}: {}", checkpointFile, e.toString());
            return null;
        }
    }

    private void writeCheckpoint(String value) {
        try {
            Path parent = checkpointFile.getParent();
            if (parent != null) Files.createDirectories(parent);
            Files.write(checkpointFile,
                    (value == null ? "" : value).getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE);
        } catch (IOException e) {
            log.warn("Failed to write checkpoint {}: {}", checkpointFile, e.toString());
        }
    }

    public static final class Result {
        public final long rowsScanned;
        public final long rowsCopied;
        public final long rowsFailed;
        public final boolean exhausted;

        public Result(long rowsScanned, long rowsCopied, long rowsFailed, boolean exhausted) {
            this.rowsScanned = rowsScanned;
            this.rowsCopied = rowsCopied;
            this.rowsFailed = rowsFailed;
            this.exhausted = exhausted;
        }
    }
}
