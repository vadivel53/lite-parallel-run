package com.example.dbtester.common.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Represents one row of the load-test schema:
 *
 *   CREATE TABLE load_test.user_events (
 *       user_id     uuid,
 *       event_time  timestamp,
 *       event_type  text,
 *       payload     text,
 *       PRIMARY KEY (user_id, event_time)
 *   ) WITH CLUSTERING ORDER BY (event_time DESC);
 *
 * Used as the request body for write operations and as the response body for read operations.
 */
public final class UserEvent {

    private final UUID userId;
    private final Instant eventTime;
    private final String eventType;
    private final String payload;

    @JsonCreator
    public UserEvent(
            @JsonProperty("userId") UUID userId,
            @JsonProperty("eventTime") Instant eventTime,
            @JsonProperty("eventType") String eventType,
            @JsonProperty("payload") String payload) {
        this.userId = userId;
        this.eventTime = eventTime;
        this.eventType = eventType;
        this.payload = payload;
    }

    public UUID getUserId() { return userId; }
    public Instant getEventTime() { return eventTime; }
    public String getEventType() { return eventType; }
    public String getPayload() { return payload; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof UserEvent)) return false;
        UserEvent that = (UserEvent) o;
        return Objects.equals(userId, that.userId)
                && Objects.equals(eventTime, that.eventTime)
                && Objects.equals(eventType, that.eventType)
                && Objects.equals(payload, that.payload);
    }

    @Override
    public int hashCode() {
        return Objects.hash(userId, eventTime, eventType, payload);
    }

    @Override
    public String toString() {
        return "UserEvent{userId=" + userId
                + ", eventTime=" + eventTime
                + ", eventType='" + eventType + '\''
                + ", payload.length=" + (payload == null ? 0 : payload.length())
                + '}';
    }
}
