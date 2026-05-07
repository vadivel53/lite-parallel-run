package com.example.dbtester.yugabyte;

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
 * Yugabyte runner entry point.
 *
 * Configuration via env vars (or -D system properties):
 *
 *   YB_CONTACT_POINTS    e.g. "10.0.1.1:9042,10.0.1.2:9042"  (required)
 *   YB_DATACENTER        e.g. "datacenter1"                  (required; YCQL default is 'datacenter1')
 *   YB_KEYSPACE          default: load_test
 *   YB_USERNAME          (optional)
 *   YB_PASSWORD          (optional)
 *   YB_REPLICATION       default "{'class':'SimpleStrategy','replication_factor':1}"
 *   YB_REQUEST_TIMEOUT_MS default 5000
 *   RUNNER_PORT          default 8082
 */
public final class YugabyteRunnerMain {

    private static final Logger log = LoggerFactory.getLogger(YugabyteRunnerMain.class);

    public static void main(String[] args) {
        String contactPoints = required("YB_CONTACT_POINTS");
        String datacenter    = required("YB_DATACENTER");
        String keyspace      = optional("YB_KEYSPACE", "load_test");
        String username      = System.getenv("YB_USERNAME");
        String password      = System.getenv("YB_PASSWORD");
        String replication   = optional("YB_REPLICATION",
                "{'class':'SimpleStrategy','replication_factor':1}");
        long timeoutMs       = Long.parseLong(optional("YB_REQUEST_TIMEOUT_MS", "5000"));
        int port             = Integer.parseInt(optional("RUNNER_PORT", "8082"));

        log.info("Starting Yugabyte runner: contactPoints={}, dc={}, keyspace={}, port={}",
                contactPoints, datacenter, keyspace, port);

        DriverConfigLoader cfg = DriverConfigLoader.programmaticBuilder()
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofMillis(timeoutMs))
                .withString(DefaultDriverOption.REQUEST_CONSISTENCY, "QUORUM")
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

        try (CqlSession bootstrap = builder.build()) {
            YugabyteDataAccess.initSchema(bootstrap, keyspace, replication);
        }

        CqlSession session = builder.withKeyspace(keyspace).build();
        MetricsRegistry metrics = new MetricsRegistry("yugabyte");
        YugabyteDataAccess dao = new YugabyteDataAccess(session, keyspace, metrics);

        RunnerHttpServer server = RunnerHttpServer.builder()
                .port(port)
                .clusterLabel("yugabyte")
                .metrics(metrics)
                .schemaInit(() -> YugabyteDataAccess.initSchema(session, keyspace, replication))
                .insertFn(dao::insert)
                .updateFn(dao::update)
                .deleteFn(dao::delete)
                .readFn(dao::read)
                .scanFn(dao::scan)
                .gaugeUpdater(dao::updateGauges)
                .shutdownHook(session::close)
                .build();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("JVM shutdown — closing CqlSession (YB)");
            try { session.close(); } catch (Exception e) { log.warn("close: {}", e.toString()); }
        }, "yb-shutdown"));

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
