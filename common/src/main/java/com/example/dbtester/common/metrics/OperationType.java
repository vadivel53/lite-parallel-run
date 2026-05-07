package com.example.dbtester.common.metrics;

public enum OperationType {
    INSERT,
    UPDATE,
    DELETE,
    READ_POINT,
    READ_PARTITION,
    READ_RANGE,
    BACKFILL_SCAN,
    BACKFILL_WRITE
}
