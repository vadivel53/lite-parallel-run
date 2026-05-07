package com.example.dbtester.common.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * Standard response from a runner for any operation.
 * Captures success/failure, latency, error category, and payload (for reads).
 */
public final class OperationResult {

    public enum Status { SUCCESS, FAILED, TIMEOUT, UNAVAILABLE, NOT_FOUND }

    private final Status status;
    private final long latencyNanos;
    private final String errorClass;       // e.g. "DriverTimeoutException"
    private final String errorMessage;     // truncated for log noise
    private final List<UserEvent> rows;    // populated for reads only

    @JsonCreator
    public OperationResult(
            @JsonProperty("status") Status status,
            @JsonProperty("latencyNanos") long latencyNanos,
            @JsonProperty("errorClass") String errorClass,
            @JsonProperty("errorMessage") String errorMessage,
            @JsonProperty("rows") List<UserEvent> rows) {
        this.status = status;
        this.latencyNanos = latencyNanos;
        this.errorClass = errorClass;
        this.errorMessage = errorMessage;
        this.rows = rows;
    }

    public static OperationResult success(long latencyNanos) {
        return new OperationResult(Status.SUCCESS, latencyNanos, null, null, null);
    }

    public static OperationResult successRead(long latencyNanos, List<UserEvent> rows) {
        return new OperationResult(Status.SUCCESS, latencyNanos, null, null, rows);
    }

    public static OperationResult notFound(long latencyNanos) {
        return new OperationResult(Status.NOT_FOUND, latencyNanos, null, null, List.of());
    }

    public static OperationResult failure(Status status, long latencyNanos, Throwable t) {
        String msg = t.getMessage();
        if (msg != null && msg.length() > 500) msg = msg.substring(0, 500);
        return new OperationResult(status, latencyNanos, t.getClass().getSimpleName(), msg, null);
    }

    public Status getStatus() { return status; }
    public long getLatencyNanos() { return latencyNanos; }
    public String getErrorClass() { return errorClass; }
    public String getErrorMessage() { return errorMessage; }
    public List<UserEvent> getRows() { return rows; }
}
