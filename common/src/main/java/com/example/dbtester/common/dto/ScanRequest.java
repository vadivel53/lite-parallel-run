package com.example.dbtester.common.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * Backfill scan request/response. The runner returns up to `pageSize` rows plus
 * an opaque pagingState that the orchestrator passes back on the next call.
 */
public final class ScanRequest {

    private final String pagingState;   // base64-encoded driver paging state, null on first call
    private final int pageSize;

    @JsonCreator
    public ScanRequest(
            @JsonProperty("pagingState") String pagingState,
            @JsonProperty("pageSize") int pageSize) {
        this.pagingState = pagingState;
        this.pageSize = pageSize <= 0 ? 1000 : pageSize;
    }

    public String getPagingState() { return pagingState; }
    public int getPageSize() { return pageSize; }

    public static final class Response {
        private final List<UserEvent> rows;
        private final String nextPagingState; // null when scan is exhausted
        private final long latencyNanos;

        @JsonCreator
        public Response(
                @JsonProperty("rows") List<UserEvent> rows,
                @JsonProperty("nextPagingState") String nextPagingState,
                @JsonProperty("latencyNanos") long latencyNanos) {
            this.rows = rows;
            this.nextPagingState = nextPagingState;
            this.latencyNanos = latencyNanos;
        }

        public List<UserEvent> getRows() { return rows; }
        public String getNextPagingState() { return nextPagingState; }
        public long getLatencyNanos() { return latencyNanos; }
        public boolean isExhausted() { return nextPagingState == null; }
    }
}
