package com.coordinatordb.jdbc;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.channels.UnresolvedAddressException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

/**
 * Zero-dependency HTTP/1.1 transport built on JDK {@link HttpClient}.
 */
final class CoordinatorHttpClient {

    private static final String HEADER_IN_TRANSACTION = "X-CoordinatorDB-In-Transaction";
    private static final int ERR_NO_METASTORE_QUORUM = CoordinatorExceptions.CODE_NO_METASTORE_QUORUM;
    private static final int ERR_NOT_METASTORE_LEADER = CoordinatorExceptions.CODE_NOT_METASTORE_LEADER;
    private static final int ERR_SHARD_FAILOVER = CoordinatorExceptions.CODE_SHARD_FAILOVER_IN_PROGRESS;

    private static final class SessionPinEntry {
        final int endpointIndex;
        volatile long expiresAtMillis;

        SessionPinEntry(int endpointIndex, long expiresAtMillis) {
            this.endpointIndex = endpointIndex;
            this.expiresAtMillis = expiresAtMillis;
        }
    }

    private final CoordinatorConfig config;
    private final HttpClient httpClient;
    private final String authorizationHeader;
    private final AtomicInteger activeEndpointIndex = new AtomicInteger(0);
    private final ConcurrentHashMap<String, SessionPinEntry> sessionPins = new ConcurrentHashMap<>();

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
        try {
            return pingWithResult(timeoutSeconds).isOk();
        } catch (Exception ignored) {
            return false;
        }
    }

    /**
     * Sends a liveness/ping request ({@code GET /ping}, or {@code GET /} when credentials
     * are configured) across configured cluster endpoints, returning a {@link PingResult}
     * for the responding endpoint or throwing {@link SQLException} if all endpoints fail.
     */
    PingResult pingWithResult(int timeoutSeconds) throws SQLException {
        long timeoutMsLong = timeoutSeconds > 0
                ? Math.min((long) timeoutSeconds * 1000L, Integer.MAX_VALUE)
                : Math.max(config.getConnectTimeoutMillis(), 5_000);
        int timeoutMs = (int) timeoutMsLong;
        int count = config.getEndpoints().size();
        int start = Math.floorMod(activeEndpointIndex.get(), count);
        SQLException lastErr = null;
        for (int offset = 0; offset < count; offset++) {
            int idx = (start + offset) % count;
            URI uri = config.hasCredentials() ? config.livenessUri(idx) : config.pingUri(idx);
            HttpRequest request = baseRequest(uri, timeoutMs).GET().build();
            long startNanos = System.nanoTime();
            try {
                HttpResponse<String> resp = httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                Duration latency = Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
                int status = resp.statusCode();
                if (status == 200) {
                    if (idx != start) {
                        activeEndpointIndex.set(idx);
                    }
                    String body = resp.body();
                    String trimmed = body == null ? "" : body.trim();
                    String message = trimmed.isEmpty() ? "Ok." : trimmed;
                    return new PingResult(true, message, latency, config.endpointBaseUrl(idx));
                }
                String retryAfter = resp.headers().firstValue("Retry-After").orElse(null);
                lastErr = CoordinatorExceptions.fromHttpError(status, resp.body(), retryAfter);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SQLException("Ping interrupted", "57014", e);
            } catch (HttpConnectTimeoutException e) {
                CoordinatorConfig.Endpoint ep = config.getEndpoints().get(idx);
                lastErr = CoordinatorExceptions.connectionFailed(
                        "Connect timeout to " + ep.host + ":" + ep.port + ": " + e.getMessage(),
                        e
                );
            } catch (HttpTimeoutException e) {
                lastErr = CoordinatorExceptions.timeout("Ping timed out after " + timeoutMs + " ms", e);
            } catch (IOException e) {
                CoordinatorConfig.Endpoint ep = config.getEndpoints().get(idx);
                if (isPreConnectFailure(e)) {
                    lastErr = CoordinatorExceptions.connectionFailed(
                            "Failed to connect to " + ep.host + ":" + ep.port + ": " + e.getMessage(),
                            e
                    );
                } else {
                    lastErr = CoordinatorExceptions.ioFailed(
                            "HTTP I/O failure against " + ep.host + ":" + ep.port + ": " + e.getMessage(),
                            e
                    );
                }
            } catch (Exception e) {
                CoordinatorConfig.Endpoint ep = config.getEndpoints().get(idx);
                lastErr = CoordinatorExceptions.ioFailed(
                        "Ping failed against " + ep.host + ":" + ep.port + ": " + e.getMessage(),
                        e
                );
            }
        }
        throw lastErr != null
                ? lastErr
                : CoordinatorExceptions.connectionFailed("Ping failed: no endpoints configured", null);
    }

    HttpQueryResponse execute(
            String database,
            String sql,
            Map<String, String> queryParams,
            boolean useGetReadOnly,
            int timeoutMillis,
            AtomicReference<CompletableFuture<?>> activeFutureRef
    ) throws SQLException {
        return execute(database, sql, queryParams, null, useGetReadOnly, timeoutMillis, activeFutureRef, null);
    }

    HttpQueryResponse execute(
            String database,
            String sql,
            Map<String, String> queryParams,
            SessionOptions session,
            boolean useGetReadOnly,
            int timeoutMillis,
            AtomicReference<CompletableFuture<?>> activeFutureRef,
            Boolean[] inTransactionSink
    ) throws SQLException {
        String sessionId = session != null ? session.sessionId : null;
        int count = config.getEndpoints().size();

        if (sessionId != null && !sessionId.isEmpty()) {
            Integer pinned = getPinnedEndpoint(sessionId);
            if (pinned != null) {
                HttpQueryResponse resp = executeOnEndpoint(pinned, database, sql, queryParams, session, useGetReadOnly, timeoutMillis, activeFutureRef, inTransactionSink);
                touchPinnedEndpoint(sessionId, session.timeoutSeconds);
                return resp;
            }
            int start = Math.floorMod(activeEndpointIndex.get(), count);
            SQLException lastErr = null;
            for (int offset = 0; offset < count; offset++) {
                int idx = (start + offset) % count;
                try {
                    HttpQueryResponse resp = executeOnEndpoint(idx, database, sql, queryParams, session, useGetReadOnly, timeoutMillis, activeFutureRef, inTransactionSink);
                    pinEndpoint(sessionId, idx, session.timeoutSeconds);
                    if (idx != start) {
                        activeEndpointIndex.set(idx);
                    }
                    return resp;
                } catch (SQLException e) {
                    if (inTransactionSink != null && inTransactionSink.length > 0 && inTransactionSink[0] != null) {
                        pinEndpoint(sessionId, idx, session.timeoutSeconds);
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
                HttpQueryResponse resp = executeOnEndpoint(idx, database, sql, queryParams, null, useGetReadOnly, timeoutMillis, activeFutureRef, inTransactionSink);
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
            AtomicReference<CompletableFuture<?>> activeFutureRef,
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
        if (activeFutureRef != null) {
            activeFutureRef.set(future);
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
            if (cause instanceof HttpConnectTimeoutException) {
                CoordinatorConfig.Endpoint ep = config.getEndpoints().get(endpointIndex);
                throw CoordinatorExceptions.connectionFailed(
                        "Connect timeout to " + ep.host + ":" + ep.port + ": " + cause.getMessage(),
                        cause
                );
            }
            if (cause instanceof HttpTimeoutException) {
                throw CoordinatorExceptions.timeout("Query timed out after " + effectiveTimeout + " ms", cause);
            }
            CoordinatorConfig.Endpoint ep = config.getEndpoints().get(endpointIndex);
            if (isPreConnectFailure(cause)) {
                throw CoordinatorExceptions.connectionFailed(
                        "Failed to connect to " + ep.host + ":" + ep.port + ": " + cause.getMessage(),
                        cause
                );
            }
            throw CoordinatorExceptions.ioFailed(
                    "HTTP I/O failure against " + ep.host + ":" + ep.port + ": " + cause.getMessage(),
                    cause
            );
        } finally {
            if (activeFutureRef != null) {
                activeFutureRef.compareAndSet(future, null);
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
            boolean statefulSession = sessionId != null && !sessionId.isEmpty();
            return new HttpQueryResponse(status, contentType, hasHeader, inTransaction, statefulSession, body);
        }

        String errorBody;
        try (InputStream errStream = body) {
            errorBody = new String(errStream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            errorBody = "HTTP error " + status + " (failed to read error body: " + e.getMessage() + ")";
        }
        String retryAfter = response.headers().firstValue("Retry-After").orElse(null);
        throw CoordinatorExceptions.fromHttpError(status, errorBody, retryAfter);
    }

    private static boolean isPreConnectFailure(Throwable err) {
        Throwable cur = err;
        int depth = 0;
        while (cur != null && depth < 8) {
            if (cur instanceof ConnectException
                    || cur instanceof UnknownHostException
                    || cur instanceof UnresolvedAddressException
                    || cur instanceof HttpConnectTimeoutException) {
                return true;
            }
            cur = cur.getCause();
            depth++;
        }
        return false;
    }

    private static boolean shouldFailover(SQLException e, boolean isReadOnly) {
        int code = e.getErrorCode();
        if (code == ERR_NOT_METASTORE_LEADER || code == ERR_NO_METASTORE_QUORUM || code == ERR_SHARD_FAILOVER) {
            return true;
        }
        String state = e.getSQLState();
        // 08001 is strictly pre-connect dial failure (safe for both reads and writes).
        if ("08001".equals(state)) {
            return true;
        }
        // Read-only queries may also fail over on 503/53300 and post-connect I/O or 502 (08006).
        return isReadOnly && ("53300".equals(state) || "08006".equals(state));
    }

    void forgetSessionPin(String sessionId) {
        if (sessionId != null && !sessionId.isEmpty()) {
            sessionPins.remove(sessionId);
        }
    }

    private Integer getPinnedEndpoint(String sessionId) {
        SessionPinEntry entry = sessionPins.get(sessionId);
        if (entry == null) {
            return null;
        }
        if (System.currentTimeMillis() > entry.expiresAtMillis) {
            sessionPins.remove(sessionId, entry);
            return null;
        }
        return entry.endpointIndex;
    }

    private void pinEndpoint(String sessionId, int idx, int timeoutSeconds) {
        long ttlMs = Math.max(timeoutSeconds, CoordinatorConfig.DEFAULT_SESSION_TIMEOUT_SECONDS) * 1000L + 30_000L;
        sessionPins.put(sessionId, new SessionPinEntry(idx, System.currentTimeMillis() + ttlMs));
        if (sessionPins.size() > 4096) {
            long now = System.currentTimeMillis();
            sessionPins.entrySet().removeIf(e -> now > e.getValue().expiresAtMillis);
        }
    }

    private void touchPinnedEndpoint(String sessionId, int timeoutSeconds) {
        SessionPinEntry entry = sessionPins.get(sessionId);
        if (entry != null) {
            long ttlMs = Math.max(timeoutSeconds, CoordinatorConfig.DEFAULT_SESSION_TIMEOUT_SECONDS) * 1000L + 30_000L;
            entry.expiresAtMillis = System.currentTimeMillis() + ttlMs;
        }
    }

    void closeSession(String sessionId, int timeoutMillis) {
        if (sessionId == null || sessionId.isEmpty()) {
            return;
        }
        SessionPinEntry removed = sessionPins.remove(sessionId);
        int idx = removed != null ? removed.endpointIndex : Math.floorMod(activeEndpointIndex.get(), config.getEndpoints().size());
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
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri);
        Map<String, String> merged = new LinkedHashMap<>();
        Map<String, String> lowerKey = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : config.getHeaders().entrySet()) {
            String k = e.getKey();
            String lk = k.toLowerCase(Locale.ROOT);
            String prev = lowerKey.put(lk, k);
            if (prev != null && !prev.equals(k)) {
                merged.remove(prev);
            }
            merged.put(k, e.getValue());
        }
        if (!lowerKey.containsKey("user-agent")) {
            merged.put("User-Agent", config.getClientName());
        }
        if (authorizationHeader != null && !lowerKey.containsKey("authorization")) {
            merged.put("Authorization", authorizationHeader);
        }
        for (Map.Entry<String, String> e : merged.entrySet()) {
            builder.header(e.getKey(), e.getValue());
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
            SSLParameters sslParams = new SSLParameters();
            sslParams.setProtocols(new String[]{"TLSv1.3", "TLSv1.2"});
            builder.sslParameters(sslParams);

            TrustManager[] trustManagers = null;
            if (!config.isSslVerify()) {
                trustManagers = createTrustAllManagers();
            } else if (config.getSslCa() != null) {
                trustManagers = createCustomCaTrustManagers(config.getSslCa());
            }

            KeyManager[] keyManagers = null;
            if (config.getSslCert() != null && config.getSslKey() != null) {
                keyManagers = createMtlsKeyManagers(config.getSslCert(), config.getSslKey());
            }

            if (trustManagers != null || keyManagers != null) {
                try {
                    SSLContext sslContext = SSLContext.getInstance("TLS");
                    sslContext.init(keyManagers, trustManagers, new SecureRandom());
                    builder.sslContext(sslContext);
                } catch (GeneralSecurityException e) {
                    throw CoordinatorExceptions.connectionFailed("Failed to initialize TLS context: " + e.getMessage(), e);
                }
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

    private static TrustManager[] createCustomCaTrustManagers(String pemPath) throws SQLException {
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
            return tmf.getTrustManagers();
        } catch (SQLException e) {
            throw e;
        } catch (IOException | GeneralSecurityException e) {
            throw CoordinatorExceptions.connectionFailed("Failed to load sslCa PEM bundle '" + pemPath + "': " + e.getMessage(), e);
        }
    }

    private static KeyManager[] createMtlsKeyManagers(String certPath, String keyPath) throws SQLException {
        try {
            byte[] certBytes = Files.readAllBytes(Path.of(certPath));
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> certs = cf.generateCertificates(new ByteArrayInputStream(certBytes));
            if (certs.isEmpty()) {
                throw CoordinatorExceptions.invalidArgument("No X.509 certificates found in sslCert file: " + certPath);
            }
            Certificate[] chain = certs.toArray(new Certificate[0]);

            String keyPem = Files.readString(Path.of(keyPath), StandardCharsets.UTF_8);
            PrivateKey privateKey = parsePkcs8PrivateKey(keyPem);

            KeyStore ks = KeyStore.getInstance("PKCS12");
            char[] pass = new char[0];
            ks.load(null, pass);
            ks.setKeyEntry("client", privateKey, pass, chain);

            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, pass);
            return kmf.getKeyManagers();
        } catch (SQLException e) {
            throw e;
        } catch (IOException | GeneralSecurityException e) {
            throw CoordinatorExceptions.connectionFailed("Failed to load mTLS client cert/key: " + e.getMessage(), e);
        }
    }

    private static PrivateKey parsePkcs8PrivateKey(String pem) throws GeneralSecurityException {
        String stripped = pem
                .replaceAll("-----BEGIN [A-Z ]+-----", "")
                .replaceAll("-----END [A-Z ]+-----", "")
                .replaceAll("\\s+", "");
        byte[] der = Base64.getDecoder().decode(stripped);
        PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
        for (String alg : new String[]{"RSA", "EC", "Ed25519"}) {
            try {
                return KeyFactory.getInstance(alg).generatePrivate(spec);
            } catch (GeneralSecurityException ignored) {
                // Try next algorithm.
            }
        }
        throw new GeneralSecurityException("Unsupported PKCS#8 private key algorithm (expected RSA, EC, or Ed25519)");
    }

    private static TrustManager[] createTrustAllManagers() {
        return new TrustManager[]{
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
        final boolean statefulSession;
        final InputStream body;

        HttpQueryResponse(int statusCode, String contentType, boolean hasHeader, Boolean inTransaction, InputStream body) {
            this(statusCode, contentType, hasHeader, inTransaction, inTransaction != null, body);
        }

        HttpQueryResponse(
                int statusCode,
                String contentType,
                boolean hasHeader,
                Boolean inTransaction,
                boolean statefulSession,
                InputStream body
        ) {
            this.statusCode = statusCode;
            this.contentType = contentType;
            this.hasHeader = hasHeader;
            this.inTransaction = inTransaction;
            this.statefulSession = statefulSession;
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
