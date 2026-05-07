package com.example.dbtester.common.config;

/**
 * Shared HTTP path contract between the orchestrator and each runner JVM.
 * Both Cassandra-runner and Yugabyte-runner expose exactly this surface.
 */
public final class RunnerEndpoints {

    private RunnerEndpoints() {}

    public static final String HEALTH       = "/health";
    public static final String SCHEMA_INIT  = "/schema/init";
    public static final String INSERT       = "/op/insert";
    public static final String UPDATE       = "/op/update";
    public static final String DELETE       = "/op/delete";
    public static final String READ         = "/op/read";
    public static final String SCAN         = "/op/scan";   // backfill use
    public static final String METRICS      = "/metrics";
    public static final String SHUTDOWN     = "/admin/shutdown";
}
