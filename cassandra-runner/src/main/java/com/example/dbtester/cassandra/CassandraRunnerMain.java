package com.example.dbtester.cassandra;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.CqlSessionBuilder;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.example.dbtester.common.config.RunnerHttpServer;
import com.example.dbtester.common.metrics.MetricsRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.time.Duration;

/**
 * Cassandra runner entry point.
 *
 * Configuration is read from environment variables (preferred) or system properties (-D).
 * No connection details are baked in.
 *
 *   CASS_CONTACT_POINTS    e.g. "10.0.0.1:9042,10.0.0.2:9042"  (required)
 *   CASS_DATACENTER        e.g. "dc1"                          (required)
 *   CASS_KEYSPACE          e.g. "load_test"                    (default: load_test)
 *   CASS_USERNAME          (optional)
 *   CASS_PASSWORD          (optional)
 *   CASS_REPLICATION       e.g. "{'class':'SimpleStrategy','replication_factor':1}"
 *                          (default for single-node dev)
 *   CASS_REQUEST_TIMEOUT_MS default 5000
 *   RUNNER_PORT            default 8081
 */
public final class CassandraRunnerMain {

    private static final Logger log = LoggerFactory.getLogger(CassandraRunnerMain.class);

    public static void main(String[] args) {
        String contactPoints = required("CASS_CONTACT_POINTS");
        String datacenter    = required("CASS_DATACENTER");
        String keyspace      = optional("CASS_KEYSPACE", "load_test");
        String username      = System.getenv("CASS_USERNAME");
        String password      = System.getenv("CASS_PASSWORD");
        String replication   = optional("CASS_REPLICATION",
                "{'class':'SimpleStrategy','replication_factor':1}");
        long timeoutMs       = Long.parseLong(optional("CASS_REQUEST_TIMEOUT_MS", "5000"));
        int port             = Integer.parseInt(optional("RUNNER_PORT", "8081"));

        log.info("Starting Cassandra runner: contactPoints={}, dc={}, keyspace={}, port={}",
                contactPoints, datacenter, keyspace, port);

        DriverConfigLoader cfg = DriverConfigLoader.programmaticBuilder()
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofMillis(timeoutMs))
                .withString(DefaultDriverOption.REQUEST_CONSISTENCY, "LOCAL_QUORUM")
                .withInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE, 4)
                .build();

        CqlSessionBuilder builder = CqlSession.builder()
                .withConfigLoader(cfg)
                .withLocalDatacenter(datacenter);

        for (String hp : contactPoints.split(",")) {
            String[] parts = hp.trim().split(":");
            int p = parts.length > 1 ? Integer.parseInt(parts[1]) : 9042;
            builder.addContactPoint(new InetSocketAddress(parts[0], p));
        }
        if (username != null && password != null) {
            builder.withAuthCredentials(username, password);
        }

        // Bootstrap session without keyspace, create schema, then close + reopen with keyspace bound.
        try (CqlSession bootstrap = builder.build()) {
            CassandraDataAccess.initSchema(bootstrap, keyspace, replication);
        }

        CqlSession session = builder.withKeyspace(keyspace).build();
        MetricsRegistry metrics = new MetricsRegistry("cassandra");
        CassandraDataAccess dao = new CassandraDataAccess(session, keyspace, metrics);

        RunnerHttpServer server = RunnerHttpServer.builder()
                .port(port)
                .clusterLabel("cassandra")
                .metrics(metrics)
                .schemaInit(() -> {/* already done at startup, idempotent if re-called */
                    CassandraDataAccess.initSchema(session, keyspace, replication);
                })
                .insertFn(dao::insert)
                .updateFn(dao::update)
                .deleteFn(dao::delete)
                .readFn(dao::read)
                .scanFn(dao::scan)
                .gaugeUpdater(dao::updateGauges)
                .shutdownHook(session::close)
                .build();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("JVM shutdown — closing CqlSession");
            try { session.close(); } catch (Exception e) { log.warn("close: {}", e.toString()); }
        }, "cass-shutdown"));

        server.start();
    }

    private static String required(String name) {
        String v = System.getenv(name);
        if (v == null) v = System.getProperty(name);
        if (v == null || v.isBlank()) {
            throw new IllegalStateException("Missing required env/sys property: " + name);
        }
        return v;
    }

    private static String optional(String name, String def) {
        String v = System.getenv(name);
        if (v == null) v = System.getProperty(name);
        return (v == null || v.isBlank()) ? def : v;
    }
}
