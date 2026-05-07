package com.example.dbtester.cassandra;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.metadata.NodeState;
import com.datastax.oss.driver.api.core.servererrors.QueryExecutionException;
import com.datastax.oss.driver.api.core.servererrors.ReadTimeoutException;
import com.datastax.oss.driver.api.core.servererrors.UnavailableException;
import com.datastax.oss.driver.api.core.servererrors.WriteTimeoutException;
import com.example.dbtester.common.dto.DeleteRequest;
import com.example.dbtester.common.dto.OperationResult;
import com.example.dbtester.common.dto.ReadRequest;
import com.example.dbtester.common.dto.ScanRequest;
import com.example.dbtester.common.dto.UserEvent;
import com.example.dbtester.common.metrics.MetricsRegistry;
import com.example.dbtester.common.metrics.OperationType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * All Cassandra-side CQL operations for the load test.
 * Uses prepared statements and the DataStax 4.x async-friendly API (synchronous for clarity here;
 * concurrency comes from many in-flight threads on the orchestrator).
 */
public final class CassandraDataAccess {

    private static final Logger log = LoggerFactory.getLogger(CassandraDataAccess.class);

    private final CqlSession session;
    private final String keyspace;
    private final MetricsRegistry metrics;

    private final PreparedStatement psInsert;
    private final PreparedStatement psUpdate;
    private final PreparedStatement psDelete;
    private final PreparedStatement psReadPoint;
    private final PreparedStatement psReadPartition;
    private final PreparedStatement psReadRange;
    private final PreparedStatement psScan;

    public CassandraDataAccess(CqlSession session, String keyspace, MetricsRegistry metrics) {
        this.session = session;
        this.keyspace = keyspace;
        this.metrics = metrics;

        this.psInsert = session.prepare(
                "INSERT INTO " + keyspace + ".user_events (user_id, event_time, event_type, payload) "
                + "VALUES (?, ?, ?, ?)");
        this.psUpdate = session.prepare(
                "UPDATE " + keyspace + ".user_events SET event_type=?, payload=? "
                + "WHERE user_id=? AND event_time=?");
        this.psDelete = session.prepare(
                "DELETE FROM " + keyspace + ".user_events WHERE user_id=? AND event_time=?");
        this.psReadPoint = session.prepare(
                "SELECT user_id, event_time, event_type, payload FROM " + keyspace + ".user_events "
                + "WHERE user_id=? AND event_time=?");
        this.psReadPartition = session.prepare(
                "SELECT user_id, event_time, event_type, payload FROM " + keyspace + ".user_events "
                + "WHERE user_id=? LIMIT ?");
        this.psReadRange = session.prepare(
                "SELECT user_id, event_time, event_type, payload FROM " + keyspace + ".user_events "
                + "WHERE user_id=? AND event_time>=? AND event_time<=? LIMIT ?");
        this.psScan = session.prepare(
                "SELECT user_id, event_time, event_type, payload FROM " + keyspace + ".user_events");
    }

    // -------- schema --------

    public static void initSchema(CqlSession session, String keyspace, String replicationStrategy) {
        log.info("Initializing schema for keyspace={}", keyspace);
        // Replication strategy is taken from env so the same code works against single-node and multi-DC.
        session.execute(SimpleStatement.newInstance(
                "CREATE KEYSPACE IF NOT EXISTS " + keyspace + " WITH REPLICATION = " + replicationStrategy));
        session.execute(SimpleStatement.newInstance(
                "CREATE TABLE IF NOT EXISTS " + keyspace + ".user_events ("
              + "  user_id uuid, "
              + "  event_time timestamp, "
              + "  event_type text, "
              + "  payload text, "
              + "  PRIMARY KEY (user_id, event_time)"
              + ") WITH CLUSTERING ORDER BY (event_time DESC)"));
        log.info("Schema ready");
    }

    // -------- writes --------

    public OperationResult insert(UserEvent e) {
        long start = System.nanoTime();
        try {
            BoundStatement bound = psInsert.bind(e.getUserId(), e.getEventTime(), e.getEventType(), e.getPayload());
            session.execute(bound);
            long elapsed = System.nanoTime() - start;
            metrics.forOp(OperationType.INSERT).recordSuccess(elapsed);
            return OperationResult.success(elapsed);
        } catch (Exception ex) {
            return classifyAndRecord(OperationType.INSERT, start, ex);
        }
    }

    public OperationResult update(UserEvent e) {
        long start = System.nanoTime();
        try {
            BoundStatement bound = psUpdate.bind(e.getEventType(), e.getPayload(), e.getUserId(), e.getEventTime());
            session.execute(bound);
            long elapsed = System.nanoTime() - start;
            metrics.forOp(OperationType.UPDATE).recordSuccess(elapsed);
            return OperationResult.success(elapsed);
        } catch (Exception ex) {
            return classifyAndRecord(OperationType.UPDATE, start, ex);
        }
    }

    public OperationResult delete(DeleteRequest r) {
        long start = System.nanoTime();
        try {
            session.execute(psDelete.bind(r.getUserId(), r.getEventTime()));
            long elapsed = System.nanoTime() - start;
            metrics.forOp(OperationType.DELETE).recordSuccess(elapsed);
            return OperationResult.success(elapsed);
        } catch (Exception ex) {
            return classifyAndRecord(OperationType.DELETE, start, ex);
        }
    }

    // -------- reads --------

    public OperationResult read(ReadRequest r) {
        long start = System.nanoTime();
        OperationType opType = r.isPointRead() ? OperationType.READ_POINT
                : r.isRangeRead() ? OperationType.READ_RANGE
                : OperationType.READ_PARTITION;
        try {
            ResultSet rs;
            if (r.isPointRead()) {
                rs = session.execute(psReadPoint.bind(r.getUserId(), r.getEventTime()));
            } else if (r.isRangeRead()) {
                int limit = r.getLimit() == null ? 100 : r.getLimit();
                rs = session.execute(psReadRange.bind(r.getUserId(), r.getRangeFrom(), r.getRangeTo(), limit));
            } else {
                int limit = r.getLimit() == null ? 100 : r.getLimit();
                rs = session.execute(psReadPartition.bind(r.getUserId(), limit));
            }
            List<UserEvent> rows = new ArrayList<>();
            for (Row row : rs) rows.add(toEvent(row));

            long elapsed = System.nanoTime() - start;
            if (rows.isEmpty()) {
                metrics.forOp(opType).recordNotFound(elapsed);
                return OperationResult.notFound(elapsed);
            }
            metrics.forOp(opType).recordSuccess(elapsed);
            return OperationResult.successRead(elapsed, rows);
        } catch (Exception ex) {
            return classifyAndRecord(opType, start, ex);
        }
    }

    // -------- backfill scan --------

    public ScanRequest.Response scan(ScanRequest req) {
        long start = System.nanoTime();
        try {
            BoundStatement bound = psScan.bind().setPageSize(req.getPageSize());
            if (req.getPagingState() != null && !req.getPagingState().isEmpty()) {
                ByteBuffer state = ByteBuffer.wrap(Base64.getDecoder().decode(req.getPagingState()));
                bound = bound.setPagingState(state);
            }
            ResultSet rs = session.execute(bound);

            List<UserEvent> rows = new ArrayList<>(req.getPageSize());
            int remaining = rs.getAvailableWithoutFetching();
            for (int i = 0; i < remaining; i++) rows.add(toEvent(rs.one()));

            ByteBuffer nextState = rs.getExecutionInfo().getPagingState();
            String encoded = nextState == null ? null
                    : Base64.getEncoder().encodeToString(toByteArray(nextState));

            long elapsed = System.nanoTime() - start;
            metrics.forOp(OperationType.BACKFILL_SCAN).recordSuccess(elapsed);
            return new ScanRequest.Response(rows, encoded, elapsed);
        } catch (Exception ex) {
            long elapsed = System.nanoTime() - start;
            metrics.forOp(OperationType.BACKFILL_SCAN).recordFailure(elapsed, ex.getClass().getSimpleName());
            log.warn("scan failed: {}", ex.toString());
            return new ScanRequest.Response(List.of(), null, elapsed);
        }
    }

    // -------- gauges --------

    public void updateGauges(MetricsRegistry m) {
        long known = session.getMetadata().getNodes().size();
        long up = session.getMetadata().getNodes().values().stream()
                .filter(n -> n.getState() == NodeState.UP).count();
        // DataStax driver doesn't trivially expose in-flight count without metrics module; leave 0.
        m.updateGauges(0L, 0L, known, up);
    }

    // -------- helpers --------

    private OperationResult classifyAndRecord(OperationType op, long startNanos, Exception ex) {
        long elapsed = System.nanoTime() - startNanos;
        String cls = ex.getClass().getSimpleName();
        if (ex instanceof DriverTimeoutException
                || ex instanceof WriteTimeoutException
                || ex instanceof ReadTimeoutException) {
            metrics.forOp(op).recordTimeout(elapsed, cls);
            return OperationResult.failure(OperationResult.Status.TIMEOUT, elapsed, ex);
        }
        if (ex instanceof UnavailableException) {
            metrics.forOp(op).recordUnavailable(elapsed, cls);
            return OperationResult.failure(OperationResult.Status.UNAVAILABLE, elapsed, ex);
        }
        if (ex instanceof QueryExecutionException) {
            metrics.forOp(op).recordFailure(elapsed, cls);
            return OperationResult.failure(OperationResult.Status.FAILED, elapsed, ex);
        }
        metrics.forOp(op).recordFailure(elapsed, cls);
        return OperationResult.failure(OperationResult.Status.FAILED, elapsed, ex);
    }

    private static UserEvent toEvent(Row row) {
        return new UserEvent(
                row.getUuid("user_id"),
                row.getInstant("event_time"),
                row.getString("event_type"),
                row.getString("payload"));
    }

    private static byte[] toByteArray(ByteBuffer buf) {
        byte[] arr = new byte[buf.remaining()];
        buf.duplicate().get(arr);
        return arr;
    }
}
