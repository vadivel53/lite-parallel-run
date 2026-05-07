package com.example.dbtester.orchestrator.client;

import com.example.dbtester.common.config.JsonMapper;
import com.example.dbtester.common.config.RunnerEndpoints;
import com.example.dbtester.common.dto.DeleteRequest;
import com.example.dbtester.common.dto.OperationResult;
import com.example.dbtester.common.dto.ReadRequest;
import com.example.dbtester.common.dto.ScanRequest;
import com.example.dbtester.common.dto.UserEvent;
import com.example.dbtester.common.metrics.MetricsRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Thin HTTP client that talks to one runner JVM (Cassandra or Yugabyte).
 * Uses the JDK 17 HttpClient — no extra dependency.
 *
 * The orchestrator instantiates one of these per cluster.
 */
public final class RunnerClient {

    private static final Logger log = LoggerFactory.getLogger(RunnerClient.class);

    private final String label;
    private final String baseUrl;
    private final HttpClient http;
    private final Duration requestTimeout;
    private final ObjectMapper mapper = JsonMapper.get();

    public RunnerClient(String label, String baseUrl, Duration requestTimeout) {
        this.label = label;
        this.baseUrl = baseUrl.replaceAll("/$", "");
        this.requestTimeout = requestTimeout == null ? Duration.ofSeconds(30) : requestTimeout;
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    public String label() { return label; }

    public boolean ping() {
        try {
            HttpResponse<String> r = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + RunnerEndpoints.HEALTH))
                            .timeout(Duration.ofSeconds(5)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            return r.statusCode() == 200;
        } catch (Exception e) {
            log.warn("[{}] ping failed: {}", label, e.toString());
            return false;
        }
    }

    public void initSchema() throws Exception {
        post(RunnerEndpoints.SCHEMA_INIT, "{}", String.class);
    }

    public OperationResult insert(UserEvent e)        { return safePost(RunnerEndpoints.INSERT, e); }
    public OperationResult update(UserEvent e)        { return safePost(RunnerEndpoints.UPDATE, e); }
    public OperationResult delete(DeleteRequest r)    { return safePost(RunnerEndpoints.DELETE, r); }
    public OperationResult read(ReadRequest r)        { return safePost(RunnerEndpoints.READ, r); }

    public ScanRequest.Response scan(ScanRequest req) {
        try {
            return post(RunnerEndpoints.SCAN, req, ScanRequest.Response.class);
        } catch (Exception ex) {
            log.error("[{}] scan failed: {}", label, ex.toString());
            return new ScanRequest.Response(java.util.List.of(), null, 0L);
        }
    }

    public MetricsRegistry.RegistrySnapshot fetchMetrics() {
        try {
            HttpResponse<String> r = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + RunnerEndpoints.METRICS))
                            .timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            return mapper.readValue(r.body(), MetricsRegistry.RegistrySnapshot.class);
        } catch (Exception e) {
            log.warn("[{}] metrics fetch failed: {}", label, e.toString());
            return null;
        }
    }

    public void shutdown() {
        try { post(RunnerEndpoints.SHUTDOWN, "{}", String.class); }
        catch (Exception e) { log.warn("[{}] shutdown call failed: {}", label, e.toString()); }
    }

    // -------- internals --------

    private OperationResult safePost(String path, Object body) {
        try {
            return post(path, body, OperationResult.class);
        } catch (Exception ex) {
            log.warn("[{}] {} HTTP failure: {}", label, path, ex.toString());
            return new OperationResult(
                    OperationResult.Status.FAILED, 0L,
                    "HttpTransportError", ex.getMessage(), null);
        }
    }

    private <T> T post(String path, Object body, Class<T> respType) throws Exception {
        String json = body instanceof String ? (String) body : mapper.writeValueAsString(body);
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();
        HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() / 100 != 2) {
            throw new RuntimeException("HTTP " + r.statusCode() + " from " + path + ": " + r.body());
        }
        if (respType == String.class) return respType.cast(r.body());
        return mapper.readValue(r.body(), respType);
    }
}
