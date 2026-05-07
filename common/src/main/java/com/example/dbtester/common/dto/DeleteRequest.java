package com.example.dbtester.common.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.UUID;

public final class DeleteRequest {

    private final UUID userId;
    private final Instant eventTime;

    @JsonCreator
    public DeleteRequest(
            @JsonProperty("userId") UUID userId,
            @JsonProperty("eventTime") Instant eventTime) {
        this.userId = userId;
        this.eventTime = eventTime;
    }

    public UUID getUserId() { return userId; }
    public Instant getEventTime() { return eventTime; }
}
