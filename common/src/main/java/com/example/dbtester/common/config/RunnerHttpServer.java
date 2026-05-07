package com.example.dbtester.common.config;

import com.example.dbtester.common.dto.DeleteRequest;
import com.example.dbtester.common.dto.OperationResult;
import com.example.dbtester.common.dto.ReadRequest;
import com.example.dbtester.common.dto.ScanRequest;
import com.example.dbtester.common.dto.UserEvent;
import com.example.dbtester.common.metrics.MetricsRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.javalin.Javalin;
import io.javalin.json.JsonMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Type;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Shared HTTP server harness for runners. Both cassandra-runner and yugabyte-runner
 * reuse this — they only supply the driver-specific operations as function references.
 *
 * Why this lives in `common`: it has zero driver dependencies. The driver objects
 * are hidden behind the Function/Consumer signatures.
 */
public final class RunnerHttpServer {

    private static final Logger log = LoggerFactory.getLogger(RunnerHttpServer.class);

    private final int port;
    private final String clusterLabel;
    private final MetricsRegistry metrics;

    private final Runnable schemaInit;
    private final Function<UserEvent, OperationResult> insertFn;
    private final Function<UserEvent, OperationResult> updateFn;
    private final Function<DeleteRequest, OperationResult> deleteFn;
    private final Function<ReadRequest, OperationResult> readFn;
    private final Function<ScanRequest, ScanRequest.Response> scanFn;
    private final Consumer<MetricsRegistry> gaugeUpdater;
    private final Runnable shutdownHook;

    private Javalin app;

    public RunnerHttpServer(Builder b) {
        this.port = b.port;
        this.clusterLabel = b.clusterLabel;
        this.metrics = b.metrics;
        this.schemaInit = b.schemaInit;
        this.insertFn = b.insertFn;
        this.updateFn = b.updateFn;
        this.deleteFn = b.deleteFn;
        this.readFn = b.readFn;
        this.scanFn = b.scanFn;
        this.gaugeUpdater = b.gaugeUpdater;
        this.shutdownHook = b.shutdownHook;
    }

    public void start() {
        ObjectMapper mapper = com.example.dbtester.common.config.JsonMapper.get();
        JsonMapper jacksonMapper = new JsonMapper() {
            @Override public String toJsonString(Object obj, Type type) {
                try { return mapper.writeValueAsString(obj); }
                catch (Exception e) { throw new RuntimeException(e); }
            }
            @Override public <T> T fromJsonString(String json, Type targetType) {
                try { return mapper.readValue(json, mapper.constructType(targetType)); }
                catch (Exception e) { throw new RuntimeException(e); }
            }
        };

        app = Javalin.create(cfg -> cfg.jsonMapper(jacksonMapper));

        app.get(RunnerEndpoints.HEALTH, ctx -> ctx.json(java.util.Map.of(
                "status", "UP", "cluster", clusterLabel)));

        app.post(RunnerEndpoints.SCHEMA_INIT, ctx -> {
            schemaInit.run();
            ctx.json(java.util.Map.of("status", "ok"));
        });

        app.post(RunnerEndpoints.INSERT, ctx -> {
            UserEvent body = ctx.bodyAsClass(UserEvent.class);
            ctx.json(insertFn.apply(body));
        });

        app.post(RunnerEndpoints.UPDATE, ctx -> {
            UserEvent body = ctx.bodyAsClass(UserEvent.class);
            ctx.json(updateFn.apply(body));
        });

        app.post(RunnerEndpoints.DELETE, ctx -> {
            DeleteRequest body = ctx.bodyAsClass(DeleteRequest.class);
            ctx.json(deleteFn.apply(body));
        });

        app.post(RunnerEndpoints.READ, ctx -> {
            ReadRequest body = ctx.bodyAsClass(ReadRequest.class);
            ctx.json(readFn.apply(body));
        });

        app.post(RunnerEndpoints.SCAN, ctx -> {
            ScanRequest body = ctx.bodyAsClass(ScanRequest.class);
            ctx.json(scanFn.apply(body));
        });

        app.get(RunnerEndpoints.METRICS, ctx -> {
            if (gaugeUpdater != null) {
                try { gaugeUpdater.accept(metrics); }
                catch (Exception e) { log.warn("gauge update failed: {}", e.toString()); }
            }
            ctx.json(metrics.snapshot());
        });

        app.post(RunnerEndpoints.SHUTDOWN, ctx -> {
            ctx.json(java.util.Map.of("status", "shutting-down"));
            new Thread(() -> {
                try { Thread.sleep(200); } catch (InterruptedException ignored) {}
                if (shutdownHook != null) {
                    try { shutdownHook.run(); } catch (Exception e) { log.warn("shutdown hook: {}", e.toString()); }
                }
                app.stop();
                System.exit(0);
            }, "runner-shutdown").start();
        });

        app.exception(Exception.class, (e, ctx) -> {
            log.error("Unhandled error on {}", ctx.path(), e);
            ctx.status(500).json(java.util.Map.of(
                    "errorClass", e.getClass().getSimpleName(),
                    "errorMessage", String.valueOf(e.getMessage())));
        });

        app.start(port);
        log.info("[{}] runner HTTP server started on port {}", clusterLabel, port);
    }

    public void stop() {
        if (app != null) app.stop();
    }

    public static Builder builder() { return new Builder(); }

    public static final class Builder {
        private int port = 8080;
        private String clusterLabel = "unknown";
        private MetricsRegistry metrics;
        private Runnable schemaInit = () -> {};
        private Function<UserEvent, OperationResult> insertFn;
        private Function<UserEvent, OperationResult> updateFn;
        private Function<DeleteRequest, OperationResult> deleteFn;
        private Function<ReadRequest, OperationResult> readFn;
        private Function<ScanRequest, ScanRequest.Response> scanFn;
        private Consumer<MetricsRegistry> gaugeUpdater;
        private Runnable shutdownHook;

        public Builder port(int p) { this.port = p; return this; }
        public Builder clusterLabel(String s) { this.clusterLabel = s; return this; }
        public Builder metrics(MetricsRegistry m) { this.metrics = m; return this; }
        public Builder schemaInit(Runnable r) { this.schemaInit = r; return this; }
        public Builder insertFn(Function<UserEvent, OperationResult> f) { this.insertFn = f; return this; }
        public Builder updateFn(Function<UserEvent, OperationResult> f) { this.updateFn = f; return this; }
        public Builder deleteFn(Function<DeleteRequest, OperationResult> f) { this.deleteFn = f; return this; }
        public Builder readFn(Function<ReadRequest, OperationResult> f) { this.readFn = f; return this; }
        public Builder scanFn(Function<ScanRequest, ScanRequest.Response> f) { this.scanFn = f; return this; }
        public Builder gaugeUpdater(Consumer<MetricsRegistry> c) { this.gaugeUpdater = c; return this; }
        public Builder shutdownHook(Runnable r) { this.shutdownHook = r; return this; }

        public RunnerHttpServer build() { return new RunnerHttpServer(this); }
    }
}
