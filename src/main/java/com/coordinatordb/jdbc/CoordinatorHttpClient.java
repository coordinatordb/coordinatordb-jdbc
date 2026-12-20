package com.coordinatordb.jdbc;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Base64;
import java.util.Collection;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

/**
 * Zero-dependency HTTP/1.1 transport built on JDK {@link HttpClient}.
 */
final class CoordinatorHttpClient {

    private static final String HEADER_IN_TRANSACTION = "X-CoordinatorDB-In-Transaction";
    private static final int ERR_NO_METASTORE_QUORUM = 5009;
    private static final int ERR_NOT_METASTORE_LEADER = 5010;
    private static final int ERR_SHARD_FAILOVER = 5011;

    private final CoordinatorConfig config;
    private final HttpClient httpClient;
    private final String authorizationHeader;
    private final AtomicInteger activeEndpointIndex = new AtomicInteger(0);
    private final ConcurrentHashMap<String, Integer> sessionPins = new ConcurrentHashMap<>();

    CoordinatorHttpClient(CoordinatorConfig config) throws SQLException {
        this.config = config;
        this.httpClient = buildHttpClient(config);
        this.authorizationHeader = buildAuthHeader(config);
    }

    /**
     * Checks server reachability via {@code GET /ping}, and when credentials are configured,
     * validates authentication via {@code GET /}.
     */
    boolean ping(int timeoutSeconds) {
        int timeoutMs = timeoutSeconds > 0
                ? timeoutSeconds * 1000
                : Math.max(config.getConnectTimeoutMillis(), 5_000);
        int count = config.getEndpoints().size();
        int start = Math.floorMod(activeEndpointIndex.get(), count);
        for (int offset = 0; offset < count; offset++) {
            int idx = (start + offset) % count;
            try {
                URI uri = config.hasCredentials() ? config.livenessUri(idx) : config.pingUri(idx);
                HttpRequest.Builder req = baseRequest(uri, timeoutMs).GET();
                HttpResponse<String> resp = httpClient.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (resp.statusCode() == 200) {
                    if (idx != start) {
                        activeEndpointIndex.set(idx);
                    }
                    return true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } catch (Exception ignored) {
                // Try next endpoint on cluster failover.
            }
        }
        return false;
    }

    /**
     * Executes a SQL statement over CoordinatorDB's HTTP SQL endpoint and returns a streaming response.
     *
     * @param activeFutureHolder optional single-element array populated with the in-flight future so
     *                           {@link java.sql.Statement#cancel()} can abort it cleanly.
     */
    HttpQueryResponse execute(
            String database,
            String sql,
            Map<String, String> queryParams,
            boolean useGetReadOnly,
            int timeoutMillis,
            CompletableFuture<?>[] activeFutureHolder
    ) throws SQLException {
        return execute(database, sql, queryParams, null, useGetReadOnly, timeoutMillis, activeFutureHolder, null);
    }

    /**
     * Executes a SQL statement over CoordinatorDB's HTTP SQL endpoint, optionally bound to a
     * stateful HTTP session.
     *
     * @param session            optional stateful HTTP session parameters ({@code null} for stateless mode).
     * @param inTransactionSink  optional 1-element array populated with the server's
     *                           {@code X-CoordinatorDB-In-Transaction} header value even when the
     *                           statement returns an HTTP error status.
     */
    HttpQueryResponse execute(
            String database,
            String sql,
            Map<String, String> queryParams,
            SessionOptions session,
            boolean useGetReadOnly,
            int timeoutMillis,
            CompletableFuture<?>[] activeFutureHolder,
            Boolean[] inTransactionSink
    ) throws SQLException {
        String sessionId = session != null ? session.sessionId : null;
        int count = config.getEndpoints().size();

        if (sessionId != null && !sessionId.isEmpty()) {
            Integer pinned = sessionPins.get(sessionId);
            if (pinned != null) {
                return executeOnEndpoint(pinned, database, sql, queryParams, session, useGetReadOnly, timeoutMillis, activeFutureHolder, inTransactionSink);
            }
            int start = Math.floorMod(activeEndpointIndex.get(), count);
            SQLException lastErr = null;
            for (int offset = 0; offset < count; offset++) {
                int idx = (start + offset) % count;
                try {
                    HttpQueryResponse resp = executeOnEndpoint(idx, database, sql, queryParams, session, useGetReadOnly, timeoutMillis, activeFutureHolder, inTransactionSink);
                    sessionPins.put(sessionId, idx);
                    if (idx != start) {
                        activeEndpointIndex.set(idx);
                    }
                    return resp;
                } catch (SQLException e) {
                    if (inTransactionSink != null && inTransactionSink.length > 0 && inTransactionSink[0] != null) {
                        sessionPins.put(sessionId, idx);
                        throw e;
                    }
                    lastErr = e;
                    if (session.sessionCheck || offset + 1 >= count || !shouldFailover(e, false)) {
                        throw e;
                    }
                }
            }
            throw lastErr;
        }

        int start = Math.floorMod(activeEndpointIndex.get(), count);
        SQLException lastErr = null;
        for (int offset = 0; offset < count; offset++) {
            int idx = (start + offset) % count;
            try {
                HttpQueryResponse resp = executeOnEndpoint(idx, database, sql, queryParams, null, useGetReadOnly, timeoutMillis, activeFutureHolder, inTransactionSink);
                if (idx != start) {
                    activeEndpointIndex.set(idx);
                }
                return resp;
            } catch (SQLException e) {
                lastErr = e;
                if (offset + 1 >= count || !shouldFailover(e, useGetReadOnly)) {
                    throw e;
                }
            }
        }
        throw lastErr;
    }

    private HttpQueryResponse executeOnEndpoint(
            int endpointIndex,
            String database,
            String sql,
            Map<String, String> queryParams,
            SessionOptions session,
            boolean useGetReadOnly,
            int timeoutMillis,
            CompletableFuture<?>[] activeFutureHolder,
            Boolean[] inTransactionSink
    ) throws SQLException {
        int effectiveTimeout = timeoutMillis > 0 ? timeoutMillis : config.getSocketTimeoutMillis();
        String sessionId = session != null ? session.sessionId : null;
        int sessionTimeout = session != null ? session.timeoutSeconds : 0;
        boolean sessionCheck = session != null && session.sessionCheck;

        URI uri;
        HttpRequest.Builder builder;
        if (useGetReadOnly) {
            uri = config.queryUri(endpointIndex, database, sql, queryParams, sessionId, sessionTimeout, sessionCheck);
            builder = baseRequest(uri, effectiveTimeout).GET();
        } else {
            uri = config.queryUri(endpointIndex, database, null, queryParams, sessionId, sessionTimeout, sessionCheck);
            builder = baseRequest(uri, effectiveTimeout)
                    .header("Content-Type", "text/plain; charset=utf-8")
                    .POST(HttpRequest.BodyPublishers.ofString(sql, StandardCharsets.UTF_8));
        }

        CompletableFuture<HttpResponse<InputStream>> future = httpClient.sendAsync(
                builder.build(),
                HttpResponse.BodyHandlers.ofInputStream()
        );
        if (activeFutureHolder != null && activeFutureHolder.length > 0) {
            activeFutureHolder[0] = future;
        }

        HttpResponse<InputStream> response;
        try {
            response = future.get();
        } catch (CancellationException e) {
            throw new SQLException("Query was cancelled", "57014", e);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new SQLException("Query execution interrupted", "57014", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof HttpTimeoutException) {
                throw CoordinatorExceptions.timeout("Query timed out after " + effectiveTimeout + " ms", cause);
            }
            CoordinatorConfig.Endpoint ep = config.getEndpoints().get(endpointIndex);
            throw CoordinatorExceptions.connectionFailed(
                    "Failed to execute HTTP request against " + ep.host + ":" + ep.port + ": " + cause.getMessage(),
                    cause
            );
        } finally {
            if (activeFutureHolder != null && activeFutureHolder.length > 0) {
                activeFutureHolder[0] = null;
            }
        }

        int status = response.statusCode();
        String contentType = response.headers().firstValue("Content-Type").orElse("");
        Boolean inTransaction = parseInTransactionHeader(response.headers().firstValue(HEADER_IN_TRANSACTION).orElse(null));
        if (inTransactionSink != null && inTransactionSink.length > 0) {
            inTransactionSink[0] = inTransaction;
        }
        InputStream body = response.body();

        if (status >= 200 && status < 300) {
            boolean hasHeader = contentType.toLowerCase(Locale.ROOT).contains("header=present");
            return new HttpQueryResponse(status, contentType, hasHeader, inTransaction, body);
        }

        String errorBody;
        try (InputStream errStream = body) {
            errorBody = new String(errStream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            errorBody = "HTTP error " + status + " (failed to read error body: " + e.getMessage() + ")";
        }
        throw CoordinatorExceptions.fromHttpError(status, errorBody);
    }

    private static boolean shouldFailover(SQLException e, boolean isReadOnly) {
        int code = e.getErrorCode();
        if (code == ERR_NOT_METASTORE_LEADER || code == ERR_NO_METASTORE_QUORUM || code == ERR_SHARD_FAILOVER) {
            return true;
        }
        String state = e.getSQLState();
        if ("08001".equals(state)) {
            return true;
        }
        return isReadOnly && "53300".equals(state);
    }

    /**
     * Best-effort explicit close of a server-side HTTP session via {@code POST /?session_id=...&session_close=1}.
     * Rolls back any uncommitted transaction on the server immediately.
     */
    void closeSession(String sessionId, int timeoutMillis) {
        if (sessionId == null || sessionId.isEmpty()) {
            return;
        }
        Integer pinned = sessionPins.remove(sessionId);
        int idx = pinned != null ? pinned : Math.floorMod(activeEndpointIndex.get(), config.getEndpoints().size());
        int effectiveTimeout = timeoutMillis > 0 ? Math.min(timeoutMillis, 5_000) : 5_000;
        try {
            URI uri = config.closeSessionUri(idx, sessionId);
            HttpRequest request = baseRequest(uri, effectiveTimeout)
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            httpClient.send(request, HttpResponse.BodyHandlers.discarding());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception ignored) {
            // Best-effort close; server-side idle timeout reaper rolls back orphaned sessions.
        }
    }

    private static Boolean parseInTransactionHeader(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if ("1".equals(trimmed) || "true".equalsIgnoreCase(trimmed)) {
            return Boolean.TRUE;
        }
        if ("0".equals(trimmed) || "false".equalsIgnoreCase(trimmed)) {
            return Boolean.FALSE;
        }
        return null;
    }

    private HttpRequest.Builder baseRequest(URI uri, int timeoutMillis) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                .header("User-Agent", config.getClientName());
        if (authorizationHeader != null) {
            builder.header("Authorization", authorizationHeader);
        }
        if (timeoutMillis > 0) {
            builder.timeout(Duration.ofMillis(timeoutMillis));
        }
        return builder;
    }

    private static HttpClient buildHttpClient(CoordinatorConfig config) throws SQLException {
        HttpClient.Builder builder = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.NEVER);
        if (config.getConnectTimeoutMillis() > 0) {
            builder.connectTimeout(Duration.ofMillis(config.getConnectTimeoutMillis()));
        }
        if (config.isSsl()) {
            if (!config.isSslVerify()) {
                builder.sslContext(createTrustAllSslContext());
            } else if (config.getSslCa() != null) {
                builder.sslContext(createCustomCaSslContext(config.getSslCa()));
            }
        }
        return builder.build();
    }

    private static String buildAuthHeader(CoordinatorConfig config) {
        if (!config.hasCredentials()) {
            return null;
        }
        String raw = config.getUser() + ":" + config.getPassword();
        String encoded = Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        return "Basic " + encoded;
    }

    private static SSLContext createCustomCaSslContext(String pemPath) throws SQLException {
        try {
            byte[] pemBytes = Files.readAllBytes(Path.of(pemPath));
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> certs = cf.generateCertificates(new ByteArrayInputStream(pemBytes));
            if (certs.isEmpty()) {
                throw CoordinatorExceptions.invalidArgument("No X.509 certificates found in sslCa file: " + pemPath);
            }
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            int idx = 0;
            for (Certificate cert : certs) {
                ks.setCertificateEntry("ca-" + idx++, cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, tmf.getTrustManagers(), new SecureRandom());
            return sslContext;
        } catch (SQLException e) {
            throw e;
        } catch (IOException | GeneralSecurityException e) {
            throw CoordinatorExceptions.connectionFailed("Failed to load sslCa PEM bundle '" + pemPath + "': " + e.getMessage(), e);
        }
    }

    private static SSLContext createTrustAllSslContext() throws SQLException {
        try {
            TrustManager[] trustAll = new TrustManager[]{
                    new X509TrustManager() {
                        @Override
                        public void checkClientTrusted(X509Certificate[] chain, String authType) {
                        }

                        @Override
                        public void checkServerTrusted(X509Certificate[] chain, String authType) {
                        }

                        @Override
                        public X509Certificate[] getAcceptedIssuers() {
                            return new X509Certificate[0];
                        }
                    }
            };
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, trustAll, new SecureRandom());
            return sslContext;
        } catch (GeneralSecurityException e) {
            throw CoordinatorExceptions.connectionFailed("Failed to initialize TLS context", e);
        }
    }

    static final class SessionOptions {
        final String sessionId;
        final int timeoutSeconds;
        final boolean sessionCheck;

        SessionOptions(String sessionId, int timeoutSeconds, boolean sessionCheck) {
            this.sessionId = sessionId;
            this.timeoutSeconds = timeoutSeconds;
            this.sessionCheck = sessionCheck;
        }
    }

    static final class HttpQueryResponse implements AutoCloseable {
        final int statusCode;
        final String contentType;
        final boolean hasHeader;
        final Boolean inTransaction;
        final InputStream body;

        HttpQueryResponse(int statusCode, String contentType, boolean hasHeader, Boolean inTransaction, InputStream body) {
            this.statusCode = statusCode;
            this.contentType = contentType;
            this.hasHeader = hasHeader;
            this.inTransaction = inTransaction;
            this.body = body;
        }

        @Override
        public void close() throws IOException {
            if (body != null) {
                body.close();
            }
        }
    }
}
