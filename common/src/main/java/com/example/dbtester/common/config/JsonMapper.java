package com.example.dbtester.common.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Shared Jackson configuration. JSR-310 module enables Instant / LocalDateTime
 * serialization as ISO-8601 strings instead of timestamps.
 */
public final class JsonMapper {

    private static final ObjectMapper INSTANCE;

    static {
        INSTANCE = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .enable(SerializationFeature.INDENT_OUTPUT);
    }

    private JsonMapper() {}

    public static ObjectMapper get() { return INSTANCE; }
}
