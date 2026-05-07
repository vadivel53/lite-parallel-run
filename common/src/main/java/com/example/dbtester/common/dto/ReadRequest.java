package com.example.dbtester.common.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.UUID;

/**
 * Read-side request. Supports three patterns:
 *   1. Point read: userId + eventTime  -> single row
 *   2. Partition read: userId only     -> all events for the user
 *   3. Range read: userId + from + to  -> events in a time window
 *
 * The runner picks the pattern based on which fields are non-null.
 */
public final class ReadRequest {

    private final UUID userId;
    private final Instant eventTime;
    private final Instant rangeFrom;
    private final Instant rangeTo;
    private final Integer limit;

    @JsonCreator
    public ReadRequest(
            @JsonProperty("userId") UUID userId,
            @JsonProperty("eventTime") Instant eventTime,
            @JsonProperty("rangeFrom") Instant rangeFrom,
            @JsonProperty("rangeTo") Instant rangeTo,
            @JsonProperty("limit") Integer limit) {
        this.userId = userId;
        this.eventTime = eventTime;
        this.rangeFrom = rangeFrom;
        this.rangeTo = rangeTo;
        this.limit = limit;
    }

    public static ReadRequest point(UUID userId, Instant eventTime) {
        return new ReadRequest(userId, eventTime, null, null, null);
    }

    public static ReadRequest partition(UUID userId, int limit) {
        return new ReadRequest(userId, null, null, null, limit);
    }

    public static ReadRequest range(UUID userId, Instant from, Instant to, int limit) {
        return new ReadRequest(userId, null, from, to, limit);
    }

    public UUID getUserId() { return userId; }
    public Instant getEventTime() { return eventTime; }
    public Instant getRangeFrom() { return rangeFrom; }
    public Instant getRangeTo() { return rangeTo; }
    public Integer getLimit() { return limit; }

    public boolean isPointRead() { return eventTime != null; }
    public boolean isRangeRead() { return rangeFrom != null && rangeTo != null; }
    public boolean isPartitionRead() { return !isPointRead() && !isRangeRead(); }
}
