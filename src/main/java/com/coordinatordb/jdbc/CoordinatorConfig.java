package com.coordinatordb.jdbc;

import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Immutable connection configuration parsed from a {@code jdbc:coordinatordb:} URL and JDBC {@link Properties}.
 *
 * <p>Supported URL forms:
 * <ul>
 *   <li>{@code jdbc:coordinatordb://[user[:password]@]host[:port][/database][?param=value&...]}</li>
 *   <li>{@code jdbc:coordinatordb:http://[user[:password]@]host[:port][/database][?param=value&...]}</li>
 *   <li>{@code jdbc:coordinatordb:https://[user[:password]@]host[:port][/database][?param=value&...]}</li>
 * </ul>
 */
final class CoordinatorConfig {

    static final String URL_PREFIX = "jdbc:coordinatordb:";
    static final int DEFAULT_HTTP_PORT = 24702;
    static final int DEFAULT_HTTPS_PORT = 443;
    static final String DEFAULT_DATABASE = "default";
    static final int DEFAULT_CONNECT_TIMEOUT_MS = 10_000;
    static final int DEFAULT_SOCKET_TIMEOUT_MS = 0;
    static final int DEFAULT_SESSION_TIMEOUT_SECONDS = 60;

    static final class Endpoint {
        final String host;
        final int port;

        Endpoint(String host, int port) {
            this.host = host;
            this.port = port;
        }
    }

    private final String scheme;
    private final String host;
    private final int port;
    private final List<Endpoint> endpoints;
    private final String database;
    private final String user;
    private final String password;
    private final boolean ssl;
    private final String sslCa;
    private final String sslCert;
    private final String sslKey;
    private final boolean sslVerify;
    private final int connectTimeoutMillis;
    private final int socketTimeoutMillis;
    private final int sessionTimeoutSeconds;
    private final boolean readOnly;
    private final String pathPrefix;
    private final String clientName;
    private final Map<String, String> headers;

    private CoordinatorConfig(
            String scheme,
            String host,
            int port,
            List<Endpoint> endpoints,
            String database,
            String user,
            String password,
            boolean ssl,
            String sslCa,
            String sslCert,
            String sslKey,
            boolean sslVerify,
            int connectTimeoutMillis,
            int socketTimeoutMillis,
            int sessionTimeoutSeconds,
            boolean readOnly,
            String pathPrefix,
            String clientName,
            Map<String, String> headers
    ) {
        this.scheme = scheme;
        this.host = host;
        this.port = port;
        this.endpoints = Collections.unmodifiableList(endpoints);
        this.database = database;
        this.user = user;
        this.password = password;
        this.ssl = ssl;
        this.sslCa = sslCa;
        this.sslCert = sslCert;
        this.sslKey = sslKey;
        this.sslVerify = sslVerify;
        this.connectTimeoutMillis = connectTimeoutMillis;
        this.socketTimeoutMillis = socketTimeoutMillis;
        this.sessionTimeoutSeconds = sessionTimeoutSeconds;
        this.readOnly = readOnly;
        this.pathPrefix = pathPrefix;
        this.clientName = clientName;
        this.headers = Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    static boolean acceptsUrl(String url) {
        if (url == null) {
            return false;
        }
        String lower = url.toLowerCase(Locale.ROOT);
        return lower.startsWith(URL_PREFIX)
                || lower.startsWith("jdbc:coordinatordb+http://")
                || lower.startsWith("jdbc:coordinatordb+https://");
    }

    static CoordinatorConfig parse(String url, Properties info) throws SQLException {
        if (!acceptsUrl(url)) {
            throw CoordinatorExceptions.invalidArgument("Unsupported JDBC URL: " + url);
        }

        String lowerUrl = url.toLowerCase(Locale.ROOT);
        boolean explicitHttps = false;
        String normalizedUriText;
        if (lowerUrl.startsWith("jdbc:coordinatordb+http://")) {
            normalizedUriText = "http://" + url.substring("jdbc:coordinatordb+http://".length());
        } else if (lowerUrl.startsWith("jdbc:coordinatordb+https://")) {
            normalizedUriText = "https://" + url.substring("jdbc:coordinatordb+https://".length());
            explicitHttps = true;
        } else {
            String remainder = url.substring(URL_PREFIX.length());
            String lowerRem = remainder.toLowerCase(Locale.ROOT);
            if (remainder.startsWith("//")) {
                normalizedUriText = "http:" + remainder;
            } else if (lowerRem.startsWith("http://")) {
                normalizedUriText = "http://" + remainder.substring(7);
            } else if (lowerRem.startsWith("https://")) {
                normalizedUriText = "https://" + remainder.substring(8);
                explicitHttps = true;
            } else if (lowerRem.startsWith("coordinatordb+http://")) {
                normalizedUriText = "http://" + remainder.substring("coordinatordb+http://".length());
            } else if (lowerRem.startsWith("coordinatordb+https://")) {
                normalizedUriText = "https://" + remainder.substring("coordinatordb+https://".length());
                explicitHttps = true;
            } else {
                throw CoordinatorExceptions.invalidArgument(
                        "Invalid CoordinatorDB JDBC URL (expected jdbc:coordinatordb://host[:port][/database]): " + url
                );
            }
        }

        // Support multi-host cluster URLs: jdbc:coordinatordb://host1:24702,host2:24702/db
        List<String> extraRawHosts = new ArrayList<>();
        normalizedUriText = extractExtraHosts(normalizedUriText, extraRawHosts);

        URI uri;
        try {
            uri = URI.create(normalizedUriText);
        } catch (IllegalArgumentException e) {
            throw new SQLException("Malformed CoordinatorDB JDBC URL: " + url, "08001", e);
        }

        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw CoordinatorExceptions.invalidArgument("Missing host in JDBC URL: " + url);
        }

        Map<String, String> paramsLower = new LinkedHashMap<>();
        Map<String, String> customHeaders = new LinkedHashMap<>();
        String rawQuery = uri.getRawQuery();
        if (rawQuery != null && !rawQuery.isEmpty()) {
            for (String pair : rawQuery.split("&")) {
                if (pair.isEmpty()) {
                    continue;
                }
                int eq = pair.indexOf('=');
                String rawKey = eq < 0 ? decodeQueryValue(pair) : decodeQueryValue(pair.substring(0, eq));
                String val = eq < 0 ? "" : decodeQueryValue(pair.substring(eq + 1));
                addParamChecked(rawKey, val, paramsLower, customHeaders, true);
            }
        }

        if (info != null) {
            for (String name : info.stringPropertyNames()) {
                String value = info.getProperty(name);
                if (value != null) {
                    addParamChecked(name, value, paramsLower, customHeaders, false);
                }
            }
        }

        String user = "";
        String password = "";
        String rawUserInfo = uri.getRawUserInfo();
        if (rawUserInfo != null && !rawUserInfo.isEmpty()) {
            int colon = rawUserInfo.indexOf(':');
            if (colon < 0) {
                user = decodeComponent(rawUserInfo);
            } else {
                user = decodeComponent(rawUserInfo.substring(0, colon));
                password = decodeComponent(rawUserInfo.substring(colon + 1));
            }
        }
        String propUser = firstPresent(paramsLower, "user", "username");
        if (propUser != null && !propUser.isEmpty()) {
            user = propUser;
        }
        String propPassword = firstPresent(paramsLower, "password");
        if (propPassword != null) {
            password = propPassword;
        }

        String sslCa = firstPresent(paramsLower, "ssl_ca", "sslca", "tls_ca");
        if (sslCa != null && sslCa.isBlank()) {
            sslCa = null;
        }
        String sslCert = firstPresent(paramsLower, "ssl_cert", "sslcert", "tls_cert");
        if (sslCert != null && sslCert.isBlank()) {
            sslCert = null;
        }
        String sslKey = firstPresent(paramsLower, "ssl_key", "sslkey", "tls_key");
        if (sslKey != null && sslKey.isBlank()) {
            sslKey = null;
        }
        if ((sslCert != null) != (sslKey != null)) {
            throw CoordinatorExceptions.invalidArgument("Both ssl_cert and ssl_key must be set for mTLS");
        }
        boolean hasCertMaterial = sslCa != null || sslCert != null || sslKey != null;

        boolean ssl = explicitHttps;
        String sslParam = firstPresent(paramsLower, "ssl", "tls");
        if (sslParam != null && !sslParam.isBlank()) {
            boolean parsedSsl = parseBoolean(sslParam, "ssl");
            if (!parsedSsl && explicitHttps) {
                throw CoordinatorExceptions.invalidArgument("Conflicting HTTPS scheme with ssl=false");
            }
            if (!parsedSsl && hasCertMaterial) {
                throw CoordinatorExceptions.invalidArgument("Conflicting ssl=false with ssl_ca/ssl_cert/ssl_key");
            }
            ssl = parsedSsl;
        } else if (hasCertMaterial) {
            ssl = true;
        }
        String scheme = ssl ? "https" : "http";

        int port = uri.getPort();
        if (port < 0) {
            port = ssl ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT;
        } else if (port == 0 || port > 65535) {
            throw CoordinatorExceptions.invalidArgument("Port out of range (1..65535): " + port);
        }

        List<Endpoint> endpoints = new ArrayList<>(1 + extraRawHosts.size());
        endpoints.add(new Endpoint(host, port));
        for (String extraRaw : extraRawHosts) {
            endpoints.add(parseExtraEndpoint(extraRaw, ssl ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT));
        }

        String database = DEFAULT_DATABASE;
        String rawPath = uri.getRawPath();
        if (rawPath != null && !rawPath.isEmpty() && !"/".equals(rawPath)) {
            String trimmedPath = rawPath.startsWith("/") ? rawPath.substring(1) : rawPath;
            while (trimmedPath.endsWith("/")) {
                trimmedPath = trimmedPath.substring(0, trimmedPath.length() - 1);
            }
            if (!trimmedPath.isEmpty()) {
                int slash = trimmedPath.indexOf('/');
                if (slash >= 0) {
                    throw CoordinatorExceptions.invalidArgument(
                            "Database path must be a single segment (use pathPrefix for reverse proxy prefixes): " + rawPath
                    );
                }
                database = decodeComponent(trimmedPath);
            }
        }
        String propDb = firstPresent(paramsLower, "database", "db");
        if (propDb != null && !propDb.isBlank()) {
            database = propDb.trim();
        }

        boolean sslVerify = true;
        String sslVerifyParam = firstPresent(paramsLower, "ssl_verify", "sslverify");
        if (sslVerifyParam != null && !sslVerifyParam.isBlank()) {
            sslVerify = parseBoolean(sslVerifyParam, "sslVerify");
        }

        int connectTimeout = DEFAULT_CONNECT_TIMEOUT_MS;
        String ctParam = firstPresent(paramsLower, "connect_timeout", "connecttimeout");
        if (ctParam != null && !ctParam.isBlank()) {
            connectTimeout = parseDurationMillis(ctParam, "connectTimeout");
        }

        int socketTimeout = DEFAULT_SOCKET_TIMEOUT_MS;
        String stParam = firstPresent(paramsLower, "query_timeout", "querytimeout", "socket_timeout", "sockettimeout");
        if (stParam != null && !stParam.isBlank()) {
            socketTimeout = parseDurationMillis(stParam, "socketTimeout");
        }

        int sessionTimeout = DEFAULT_SESSION_TIMEOUT_SECONDS;
        String sessParam = firstPresent(paramsLower, "session_timeout", "sessiontimeout");
        if (sessParam != null && !sessParam.isBlank()) {
            sessionTimeout = parseSessionTimeoutSeconds(sessParam, "sessionTimeout");
        }

        boolean readOnly = false;
        String roParam = firstPresent(paramsLower, "read_only", "readonly");
        if (roParam != null && !roParam.isBlank()) {
            readOnly = parseBoolean(roParam, "readOnly");
        }

        String pathPrefix = firstPresent(paramsLower, "path_prefix", "pathprefix");
        pathPrefix = normalizePathPrefix(pathPrefix);

        String clientName = firstPresent(paramsLower, "client_name", "clientname");
        if (clientName == null || clientName.isBlank()) {
            clientName = "coordinatordb-jdbc/" + CoordinatorVersion.VERSION;
        }

        return new CoordinatorConfig(
                scheme,
                host,
                port,
                endpoints,
                database,
                user,
                password,
                ssl,
                sslCa,
                sslCert,
                sslKey,
                sslVerify,
                connectTimeout,
                socketTimeout,
                sessionTimeout,
                readOnly,
                pathPrefix,
                clientName,
                customHeaders
        );
    }

    static DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        CoordinatorConfig parsed = null;
        try {
            if (acceptsUrl(url)) {
                parsed = parse(url, info);
            }
        } catch (SQLException ignored) {
            // Return defaults when URL is incomplete (e.g. during IDE wizard setup).
        }

        return new DriverPropertyInfo[]{
                prop("user", parsed != null ? parsed.user : "", "Username for HTTP Basic authentication"),
                prop("password", parsed != null ? parsed.password : "", "Password for HTTP Basic authentication"),
                prop("database", parsed != null ? parsed.database : DEFAULT_DATABASE, "Default database name"),
                boolProp("ssl", parsed != null && parsed.ssl, "Use HTTPS instead of HTTP (recommended behind a TLS reverse proxy)"),
                prop("sslCa", parsed != null && parsed.sslCa != null ? parsed.sslCa : "", "Path to a PEM CA certificate bundle for HTTPS verification"),
                boolProp("sslVerify", parsed == null || parsed.sslVerify, "Verify TLS server certificates (set false only for local self-signed dev proxies)"),
                prop("connectTimeout", String.valueOf(parsed != null ? parsed.connectTimeoutMillis : DEFAULT_CONNECT_TIMEOUT_MS), "HTTP connection timeout in milliseconds"),
                prop("socketTimeout", String.valueOf(parsed != null ? parsed.socketTimeoutMillis : DEFAULT_SOCKET_TIMEOUT_MS), "Per-query HTTP read timeout in milliseconds (0 = unlimited)"),
                prop("sessionTimeout", String.valueOf(parsed != null ? parsed.sessionTimeoutSeconds : DEFAULT_SESSION_TIMEOUT_SECONDS), "Idle timeout in seconds for transactional HTTP sessions"),
                boolProp("readOnly", parsed != null && parsed.readOnly, "Enforce read-only mode using HTTP GET for queries"),
                prop("pathPrefix", parsed != null ? parsed.pathPrefix : "", "Optional URL path prefix when CoordinatorDB is behind a reverse proxy")
        };
    }

    private static DriverPropertyInfo prop(String name, String value, String description) {
        DriverPropertyInfo info = new DriverPropertyInfo(name, value);
        info.description = description;
        info.required = false;
        return info;
    }

    private static DriverPropertyInfo boolProp(String name, boolean value, String description) {
        DriverPropertyInfo info = prop(name, Boolean.toString(value), description);
        info.choices = new String[]{"true", "false"};
        return info;
    }

    String getScheme() {
        return scheme;
    }

    String getHost() {
        return host;
    }

    int getPort() {
        return port;
    }

    List<Endpoint> getEndpoints() {
        return endpoints;
    }

    String getDatabase() {
        return database;
    }

    String getUser() {
        return user;
    }

    String getPassword() {
        return password;
    }

    boolean isSsl() {
        return ssl;
    }

    String getSslCa() {
        return sslCa;
    }

    String getSslCert() {
        return sslCert;
    }

    String getSslKey() {
        return sslKey;
    }

    Map<String, String> getHeaders() {
        return headers;
    }

    boolean isSslVerify() {
        return sslVerify;
    }

    int getConnectTimeoutMillis() {
        return connectTimeoutMillis;
    }

    int getSocketTimeoutMillis() {
        return socketTimeoutMillis;
    }

    int getSessionTimeoutSeconds() {
        return sessionTimeoutSeconds;
    }

    boolean isReadOnly() {
        return readOnly;
    }

    String getPathPrefix() {
        return pathPrefix;
    }

    String getClientName() {
        return clientName;
    }

    boolean hasCredentials() {
        return !user.isEmpty() || !password.isEmpty();
    }

    String getJdbcUrlWithoutCredentials(String currentDatabase) {
        String db = (currentDatabase == null || currentDatabase.isEmpty()) ? database : currentDatabase;
        String hostPart = formatHostForUri(host);
        return URL_PREFIX + scheme + "://" + hostPart + ":" + port + "/" + encodeComponent(db);
    }

    URI pingUri() {
        return pingUri(0);
    }

    URI pingUri(int endpointIndex) {
        return URI.create(baseOrigin(endpointIndex) + pathPrefix + "/ping");
    }

    URI livenessUri() {
        return livenessUri(0);
    }

    URI livenessUri(int endpointIndex) {
        return URI.create(baseOrigin(endpointIndex) + pathPrefix + "/");
    }

    URI queryUri(String activeDatabase, String getQuerySql, Map<String, String> queryParams) {
        return queryUri(0, activeDatabase, getQuerySql, queryParams, null, 0, false);
    }

    URI queryUri(
            String activeDatabase,
            String getQuerySql,
            Map<String, String> queryParams,
            String sessionId,
            int sessionTimeoutSec,
            boolean sessionCheck
    ) {
        return queryUri(0, activeDatabase, getQuerySql, queryParams, sessionId, sessionTimeoutSec, sessionCheck);
    }

    URI queryUri(
            int endpointIndex,
            String activeDatabase,
            String getQuerySql,
            Map<String, String> queryParams,
            String sessionId,
            int sessionTimeoutSec,
            boolean sessionCheck
    ) {
        StringBuilder sb = new StringBuilder();
        sb.append(baseOrigin(endpointIndex)).append(pathPrefix).append("/");
        boolean first = true;
        if (activeDatabase != null && !activeDatabase.isEmpty()) {
            sb.append("?database=").append(encodeFormValue(activeDatabase));
            first = false;
        }
        if (sessionId != null && !sessionId.isEmpty()) {
            sb.append(first ? '?' : '&').append("session_id=").append(encodeFormValue(sessionId));
            first = false;
            if (sessionTimeoutSec > 0) {
                sb.append("&session_timeout=").append(sessionTimeoutSec);
            }
            if (sessionCheck) {
                sb.append("&session_check=1");
            }
        }
        if (getQuerySql != null) {
            sb.append(first ? '?' : '&').append("query=").append(encodeFormValue(getQuerySql));
            first = false;
        }
        if (queryParams != null && !queryParams.isEmpty()) {
            for (Map.Entry<String, String> entry : queryParams.entrySet()) {
                sb.append(first ? '?' : '&')
                        .append("param_")
                        .append(encodeFormValue(entry.getKey()))
                        .append('=')
                        .append(encodeFormValue(entry.getValue()));
                first = false;
            }
        }
        return URI.create(sb.toString());
    }

    URI closeSessionUri(String sessionId) {
        return closeSessionUri(0, sessionId);
    }

    URI closeSessionUri(int endpointIndex, String sessionId) {
        return URI.create(baseOrigin(endpointIndex) + pathPrefix + "/?session_id="
                + encodeFormValue(sessionId) + "&session_close=1");
    }

    String endpointBaseUrl(int endpointIndex) {
        return baseOrigin(endpointIndex) + pathPrefix;
    }

    private String baseOrigin(int endpointIndex) {
        Endpoint ep = endpoints.get(Math.floorMod(endpointIndex, endpoints.size()));
        return scheme + "://" + formatHostForUri(ep.host) + ":" + ep.port;
    }

    private static String extractExtraHosts(String uriText, List<String> extraOut) throws SQLException {
        int sep = uriText.indexOf("://");
        if (sep < 0) {
            return uriText;
        }
        int authStart = sep + 3;
        int authEnd = uriText.length();
        for (int i = authStart; i < uriText.length(); i++) {
            char c = uriText.charAt(i);
            if (c == '/' || c == '?' || c == '#') {
                authEnd = i;
                break;
            }
        }
        String authority = uriText.substring(authStart, authEnd);
        int at = authority.lastIndexOf('@');
        String userPart = at >= 0 ? authority.substring(0, at + 1) : "";
        String hostPart = at >= 0 ? authority.substring(at + 1) : authority;
        if (hostPart.indexOf(',') < 0) {
            return uriText;
        }
        List<String> hosts = splitHostList(hostPart);
        if (hosts.size() < 2) {
            return uriText;
        }
        for (String h : hosts) {
            if (h.isEmpty()) {
                throw CoordinatorExceptions.invalidArgument("Empty host in multi-host JDBC URL: " + uriText);
            }
        }
        for (int i = 1; i < hosts.size(); i++) {
            extraOut.add(hosts.get(i));
        }
        return uriText.substring(0, authStart) + userPart + hosts.get(0) + uriText.substring(authEnd);
    }

    private static List<String> splitHostList(String hostPart) {
        List<String> out = new ArrayList<>();
        boolean inBrackets = false;
        int start = 0;
        for (int i = 0; i < hostPart.length(); i++) {
            char c = hostPart.charAt(i);
            if (c == '[') {
                inBrackets = true;
            } else if (c == ']') {
                inBrackets = false;
            } else if (c == ',' && !inBrackets) {
                out.add(hostPart.substring(start, i).trim());
                start = i + 1;
            }
        }
        out.add(hostPart.substring(start).trim());
        return out;
    }

    private static Endpoint parseExtraEndpoint(String raw, int defaultPort) throws SQLException {
        URI tmp;
        try {
            tmp = URI.create("http://" + raw);
        } catch (IllegalArgumentException e) {
            throw CoordinatorExceptions.invalidArgument("Invalid cluster host: " + raw);
        }
        String h = tmp.getHost();
        if (h == null || h.isBlank()) {
            throw CoordinatorExceptions.invalidArgument("Missing host in cluster address: " + raw);
        }
        int p = tmp.getPort();
        if (p < 0) {
            p = defaultPort;
        } else if (p == 0 || p > 65535) {
            throw CoordinatorExceptions.invalidArgument("Port out of range (1..65535): " + p);
        }
        return new Endpoint(h, p);
    }

    private static String formatHostForUri(String host) {
        if (host.contains(":") && !host.startsWith("[")) {
            return "[" + host + "]";
        }
        return host;
    }

    private static String normalizePathPrefix(String raw) {
        if (raw == null || raw.isBlank() || "/".equals(raw.trim())) {
            return "";
        }
        String trimmed = raw.trim();
        if (!trimmed.startsWith("/")) {
            trimmed = "/" + trimmed;
        }
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }

    private static String firstPresent(Map<String, String> map, String... keys) {
        for (String key : keys) {
            if (map.containsKey(key)) {
                return map.get(key);
            }
        }
        return null;
    }

    private static boolean parseBoolean(String value, String name) throws SQLException {
        String lower = value.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(lower) || "1".equals(lower) || "yes".equals(lower) || "on".equals(lower)) {
            return true;
        }
        if ("false".equals(lower) || "0".equals(lower) || "no".equals(lower) || "off".equals(lower)) {
            return false;
        }
        throw CoordinatorExceptions.invalidArgument("Invalid boolean value for '" + name + "': " + value);
    }

    private static final Pattern DURATION_TOKEN = Pattern.compile("(\\d+(?:\\.\\d+)?)(ms|s|m|h)", Pattern.CASE_INSENSITIVE);

    private static void addParamChecked(
            String rawKey,
            String val,
            Map<String, String> paramsLower,
            Map<String, String> customHeaders,
            boolean strictUrlParam
    ) throws SQLException {
        if (rawKey == null || rawKey.isBlank()) {
            return;
        }
        String lower = rawKey.toLowerCase(Locale.ROOT);
        if (lower.startsWith("header.") && rawKey.length() > "header.".length()) {
            customHeaders.put(rawKey.substring("header.".length()), val);
            return;
        }
        switch (lower) {
            case "user":
            case "username":
            case "password":
            case "database":
            case "db":
            case "ssl":
            case "tls":
            case "ssl_ca":
            case "sslca":
            case "tls_ca":
            case "ssl_cert":
            case "sslcert":
            case "tls_cert":
            case "ssl_key":
            case "sslkey":
            case "tls_key":
            case "ssl_verify":
            case "sslverify":
            case "connect_timeout":
            case "connecttimeout":
            case "query_timeout":
            case "querytimeout":
            case "socket_timeout":
            case "sockettimeout":
            case "session_timeout":
            case "sessiontimeout":
            case "read_only":
            case "readonly":
            case "path_prefix":
            case "pathprefix":
            case "client_name":
            case "clientname":
                paramsLower.put(lower, val);
                return;
            default:
                if (strictUrlParam) {
                    throw CoordinatorExceptions.invalidArgument("Unknown DSN parameter: " + rawKey);
                }
        }
    }

    private static int parseDurationMillis(String value, String name) throws SQLException {
        String trimmed = value.trim();
        if (trimmed.matches("-?\\d+")) {
            return parseNonNegativeInt(trimmed, name);
        }
        long ms = parseHumanDurationMillis(trimmed, name);
        if (ms < 0 || ms > Integer.MAX_VALUE) {
            throw CoordinatorExceptions.invalidArgument("Duration out of range for '" + name + "': " + value);
        }
        return (int) ms;
    }

    private static int parseSessionTimeoutSeconds(String value, String name) throws SQLException {
        String trimmed = value.trim();
        if (trimmed.matches("-?\\d+")) {
            return parsePositiveInt(trimmed, name);
        }
        long ms = parseHumanDurationMillis(trimmed, name);
        if (ms < 1000) {
            throw CoordinatorExceptions.invalidArgument("Property '" + name + "' must be >= 1s: " + value);
        }
        return (int) (ms / 1000L);
    }

    private static long parseHumanDurationMillis(String input, String name) throws SQLException {
        Matcher m = DURATION_TOKEN.matcher(input);
        double total = 0.0;
        int matched = 0;
        while (m.find()) {
            if (m.start() != matched) {
                throw CoordinatorExceptions.invalidArgument("Invalid duration for '" + name + "': " + input);
            }
            matched = m.end();
            double num = Double.parseDouble(m.group(1));
            String unit = m.group(2).toLowerCase(Locale.ROOT);
            switch (unit) {
                case "ms":
                    total += num;
                    break;
                case "s":
                    total += num * 1000.0;
                    break;
                case "m":
                    total += num * 60_000.0;
                    break;
                case "h":
                    total += num * 3_600_000.0;
                    break;
                default:
                    throw CoordinatorExceptions.invalidArgument("Invalid duration unit for '" + name + "': " + input);
            }
        }
        if (matched == 0 || matched != input.length()) {
            throw CoordinatorExceptions.invalidArgument("Invalid duration for '" + name + "': " + input);
        }
        return Math.round(total);
    }

    private static String decodeQueryValue(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    private static int parseNonNegativeInt(String value, String name) throws SQLException {
        try {
            int parsed = Integer.parseInt(value.trim());
            if (parsed < 0) {
                throw CoordinatorExceptions.invalidArgument("Property '" + name + "' must be >= 0: " + value);
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw CoordinatorExceptions.invalidArgument("Invalid integer value for '" + name + "': " + value);
        }
    }

    private static int parsePositiveInt(String value, String name) throws SQLException {
        try {
            int parsed = Integer.parseInt(value.trim());
            if (parsed <= 0) {
                throw CoordinatorExceptions.invalidArgument("Property '" + name + "' must be > 0: " + value);
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw CoordinatorExceptions.invalidArgument("Invalid integer value for '" + name + "': " + value);
        }
    }

    private static String decodeComponent(String value) {
        return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    private static String encodeComponent(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String encodeFormValue(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}
