package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies {@code coordinatordb-jdbc} compliance against the shared machine-readable
 * CoordinatorDB Client Contract JSON vectors ({@code spec/conformance.json},
 * {@code spec/error_codes.json}, {@code spec/formats.json}).
 */
class CoordinatorContractConformanceTest {

    @Test
    @SuppressWarnings("unchecked")
    void passesAllSharedConformanceJsonVectors() throws Exception {
        Map<String, Object> spec = (Map<String, Object>) parseJson(loadSpec("conformance.json"));

        // 1. Valid DSNs
        for (Object item : (List<Object>) spec.get("dsn_valid")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String name = (String) tc.get("name");
            String dsn = (String) tc.get("dsn");
            Map<String, Object> exp = (Map<String, Object>) tc.get("expected");

            CoordinatorConfig cfg = CoordinatorConfig.parse(toJdbcUrl(dsn), null);
            assertEquals(exp.get("scheme"), cfg.getScheme(), name + ": scheme");
            assertEquals(exp.get("host"), stripBrackets(cfg.getHost()), name + ": host");
            assertEquals(((Number) exp.get("port")).intValue(), cfg.getPort(), name + ": port");
            if (exp.containsKey("endpoints")) {
                List<String> expectedEps = (List<String>) exp.get("endpoints");
                assertEquals(expectedEps.size(), cfg.getEndpoints().size(), name + ": endpoint count");
                for (int i = 0; i < expectedEps.size(); i++) {
                    CoordinatorConfig.Endpoint ep = cfg.getEndpoints().get(i);
                    assertEquals(expectedEps.get(i), ep.host + ":" + ep.port, name + ": endpoint " + i);
                }
            }
            assertEquals(exp.get("database"), cfg.getDatabase(), name + ": database");
            assertEquals(exp.get("user"), cfg.getUser(), name + ": user");
            assertEquals(exp.get("password"), cfg.getPassword(), name + ": password");
            assertEquals(exp.get("ssl"), cfg.isSsl(), name + ": ssl");
            assertEquals(exp.get("ssl_verify"), cfg.isSslVerify(), name + ": ssl_verify");
            assertEquals(((Number) exp.get("connect_timeout_ms")).intValue(), cfg.getConnectTimeoutMillis(), name + ": connect_timeout");
            assertEquals(((Number) exp.get("query_timeout_ms")).intValue(), cfg.getSocketTimeoutMillis(), name + ": query_timeout");
            assertEquals(((Number) exp.get("session_timeout_sec")).intValue(), cfg.getSessionTimeoutSeconds(), name + ": session_timeout");
            assertEquals(exp.get("read_only"), cfg.isReadOnly(), name + ": read_only");
            assertEquals(exp.get("path_prefix"), cfg.getPathPrefix(), name + ": path_prefix");
            if (exp.containsKey("client_name")) {
                assertEquals(exp.get("client_name"), cfg.getClientName(), name + ": client_name");
            }
        }

        // 2. Invalid DSNs
        for (Object badObj : (List<Object>) spec.get("dsn_invalid")) {
            String bad = (String) badObj;
            assertThrows(SQLException.class, () -> CoordinatorConfig.parse(toJdbcUrl(bad), null),
                    "expected invalid DSN to fail: " + bad);
        }

        // 3. Server error parsing
        for (Object item : (List<Object>) spec.get("server_errors")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            int status = ((Number) tc.get("http_status")).intValue();
            String body = (String) tc.get("body");
            int expCode = ((Number) tc.get("expected_code")).intValue();
            String expName = (String) tc.get("expected_name");
            String expMessage = (String) tc.get("expected_message");
            boolean expRetryable = (Boolean) tc.get("expected_retryable");
            SQLException ex = CoordinatorExceptions.fromHttpError(status, body);
            assertEquals(expCode, ex.getErrorCode(), "error code for: " + body);
            assertEquals(expName, CoordinatorException.errorName(ex), "error name for: " + body);
            assertEquals(expMessage, CoordinatorException.serverMessage(ex), "error message for: " + body);
            assertEquals(expRetryable, CoordinatorException.isRetryable(ex), "retryable for: " + body);
            assertEquals(status, CoordinatorException.httpStatus(ex), "http status for: " + body);
        }

        // 3b. Typed error subtype classification (v2.0)
        List<Object> errorSubtypes = (List<Object>) spec.get("error_subtypes");
        assertNotNull(errorSubtypes, "error_subtypes vectors must be present in conformance.json");
        assertFalse(errorSubtypes.isEmpty(), "error_subtypes vectors must not be empty");
        for (Object item : errorSubtypes) {
            Map<String, Object> tc = (Map<String, Object>) item;
            int status = ((Number) tc.get("http_status")).intValue();
            String body = (String) tc.get("body");
            int expCode = ((Number) tc.get("expected_code")).intValue();
            String expName = (String) tc.get("expected_name");
            String expSubtype = (String) tc.get("expected_subtype");

            SQLException ex = CoordinatorExceptions.fromHttpError(status, body);
            assertEquals(expCode, ex.getErrorCode(), "error_subtypes code for: " + body);
            assertEquals(expName, CoordinatorException.errorName(ex), "error_subtypes name for: " + body);
            ErrorSubtype subtype = CoordinatorException.errorSubtype(ex);
            assertNotNull(subtype, "error_subtypes subtype must not be null for: " + body);
            assertEquals(expSubtype, subtype.id(), "error_subtypes subtype for: " + body);
            assertEquals(subtype, ErrorSubtype.fromSQLException(ex), "fromSQLException consistency for: " + body);
            assertEquals(expSubtype, ErrorSubtype.classifyServerError(expCode, status).id(),
                    "classifyServerError for code=" + expCode + " status=" + status);
            if (ex instanceof CoordinatorException) {
                assertEquals(expSubtype, ((CoordinatorException) ex).errorSubtype().id(),
                        "CoordinatorException.errorSubtype() for: " + body);
            }
        }

        // 4. ColumnType parsing
        for (Object item : (List<Object>) spec.get("column_types")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String raw = (String) tc.get("raw");
            CoordinatorColumnType ct = CoordinatorColumnType.parse(raw);
            assertEquals(tc.get("base_type"), ct.getBaseTypeName(), raw + ": base_type");
            assertEquals(tc.get("nullable"), ct.isNullable(), raw + ": nullable");
            assertEquals(((Number) tc.get("precision")).intValue(), ct.getPrecision(), raw + ": precision");
            assertEquals(((Number) tc.get("scale")).intValue(), ct.getScale(), raw + ": scale");
            assertEquals(tc.get("string_tsv"), ct.isStringTsvValue(), raw + ": string_tsv");
            if (tc.containsKey("timezone")) {
                assertNotNull(ct.getTimezone(), raw + ": timezone");
                assertEquals(tc.get("timezone"), ct.getTimezone().getId(), raw + ": timezone");
            }
        }

        // 5. TSV unescaping
        for (Object item : (List<Object>) spec.get("tsv_unescape")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String raw = (String) tc.get("raw");
            boolean unescapeQuote = (Boolean) tc.get("unescape_single_quote");
            String expected = (String) tc.get("expected");
            assertEquals(expected, TsvParser.unescape(raw, unescapeQuote), "tsv_unescape: " + raw);
        }

        // 6. SQL result / read-only query classification
        for (Object item : (List<Object>) spec.get("sql_result_queries")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String sql = (String) tc.get("sql");
            assertEquals(tc.get("is_result"), SqlUtils.isResultQuery(sql), "isResultQuery: " + sql);
            assertEquals(tc.get("is_read_only"), SqlUtils.isReadOnlyQuery(sql), "isReadOnlyQuery: " + sql);
        }

        // 7. SQL positional placeholders
        for (Object item : (List<Object>) spec.get("sql_placeholders")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String sql = (String) tc.get("sql");
            int expCount = ((Number) tc.get("expected_count")).intValue();
            assertEquals(expCount, SqlUtils.splitPlaceholders(sql).size() - 1, "placeholders: " + sql);
        }

        // 8. USE <database> parsing
        for (Object item : (List<Object>) spec.get("sql_use_database")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String sql = (String) tc.get("sql");
            String exp = (String) tc.get("expected");
            String got = SqlUtils.parseUseDatabase(sql);
            assertEquals(exp, got == null ? "" : got, "parseUseDatabase: " + sql);
        }

        // 9. prepareForTsvWithTypes / hasTrailingFormatClause
        for (Object item : (List<Object>) spec.get("sql_prepare_format")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String sql = (String) tc.get("sql");
            String exp = (String) tc.get("expected");
            assertEquals(exp, SqlUtils.prepareForTsvWithTypes(sql), "prepareForTsvWithTypes: " + sql);
        }

        // 10. quoteIdentifier (including backslash + quote SQL-injection breakout vector)
        for (Object item : (List<Object>) spec.get("quote_identifier")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String raw = (String) tc.get("raw");
            String exp = (String) tc.get("expected");
            assertEquals(exp, SqlUtils.quoteIdentifier(raw), "quoteIdentifier: " + raw);
        }

        // 11. SQL literal encoding (BigInteger > u64::MAX, exact BigDecimal CAST, NaN/Inf, hex_decode, Array, Map)
        for (Object item : (List<Object>) spec.get("sql_literal_encoding")) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String kind = (String) tc.get("kind");
            Object val = decodeConformanceValue(kind, tc.get("value"));
            String exp = (String) tc.get("expected");
            assertEquals(exp, SqlUtils.formatLiteral(val), "formatLiteral: " + kind);
        }

        // 12. Lossless non-UTF-8 binary TSV streaming + empty isBeforeFirst + 503 transient exception
        byte[] rawTsv = new byte[]{
                'b', '\n',
                'S', 't', 'r', 'i', 'n', 'g', '\n',
                (byte) 0xFF, '\\', '0', (byte) 0xFE, '\n'
        };
        CoordinatorHttpClient.HttpQueryResponse fakeResp = new CoordinatorHttpClient.HttpQueryResponse(
                200, "text/tab-separated-values; charset=UTF-8; header=present", true, null,
                new ByteArrayInputStream(rawTsv)
        );
        try (CoordinatorResultSet rs = CoordinatorResultSet.fromTsvStream(null, fakeResp, 0)) {
            assertNotNull(rs);
            assertTrue(rs.isBeforeFirst());
            assertTrue(rs.next());
            assertArrayEquals(new byte[]{(byte) 0xFF, 0x00, (byte) 0xFE}, rs.getBytes(1));
            assertFalse(rs.next());
        }
        try (CoordinatorResultSet empty = CoordinatorResultSet.inMemory(null, new String[]{"x"}, new String[]{"Int32"}, List.of())) {
            assertFalse(empty.isBeforeFirst());
        }
        assertInstanceOf(
                SQLTransientConnectionException.class,
                CoordinatorExceptions.fromHttpError(503, "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy")
        );

        // 13. Retry-After header parsing
        List<Object> retryAfterVectors = (List<Object>) spec.get("retry_after");
        assertNotNull(retryAfterVectors, "retry_after vectors must be present in conformance.json");
        assertFalse(retryAfterVectors.isEmpty(), "retry_after vectors must not be empty");
        Instant fixedNow = Instant.parse("2026-10-21T07:27:00Z");
        for (Object item : retryAfterVectors) {
            Map<String, Object> tc = (Map<String, Object>) item;
            String header = (String) tc.get("header");
            Object expObj = tc.get("expected_ms");
            Long expectedMs = expObj == null ? null : ((Number) expObj).longValue();
            assertEquals(expectedMs, CoordinatorExceptions.parseRetryAfterMillis(header, fixedNow),
                    "parseRetryAfterMillis for header: " + header);
            SQLException ex = CoordinatorExceptions.fromHttpError(
                    503,
                    "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy",
                    header
            );
            assertEquals(expectedMs, CoordinatorException.retryAfterMillis(ex),
                    "retryAfterMillis metadata for header: " + header);
        }
    }

    @SuppressWarnings("unchecked")
    private static Object decodeConformanceValue(String kind, Object raw) {
        switch (kind) {
            case "null":
                return null;
            case "bool":
                return raw;
            case "int64":
                return Long.parseLong(String.valueOf(raw));
            case "uint64":
            case "int128":
            case "uint128":
            case "uint256":
                return new BigInteger(String.valueOf(raw));
            case "float64_nan":
                return Double.NaN;
            case "float64_pos_inf":
                return Double.POSITIVE_INFINITY;
            case "float64_neg_inf":
                return Double.NEGATIVE_INFINITY;
            case "decimal":
                return new BigDecimal(String.valueOf(raw));
            case "string":
                return String.valueOf(raw);
            case "bytes_hex": {
                String hex = String.valueOf(raw);
                byte[] out = new byte[hex.length() / 2];
                for (int i = 0; i < out.length; i++) {
                    out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
                }
                return out;
            }
            case "date":
                return Date.valueOf(LocalDate.parse(String.valueOf(raw)));
            case "datetime_utc":
                return Instant.parse(String.valueOf(raw));
            case "uuid":
                return UUID.fromString(String.valueOf(raw));
            case "array_int64": {
                List<Object> list = (List<Object>) raw;
                List<Long> out = new ArrayList<>(list.size());
                for (Object o : list) {
                    out.add(((Number) o).longValue());
                }
                return out;
            }
            case "map_string_int64": {
                Map<String, Object> m = (Map<String, Object>) raw;
                Map<String, Long> out = new LinkedHashMap<>();
                for (Map.Entry<String, Object> e : m.entrySet()) {
                    out.put(e.getKey(), ((Number) e.getValue()).longValue());
                }
                return out;
            }
            default:
                throw new IllegalArgumentException("Unknown conformance kind: " + kind);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void parsesAll162ServerErrorCodesAnd23FormatsFromSpec() throws Exception {
        Map<String, Object> errSpec = (Map<String, Object>) parseJson(loadSpec("error_codes.json"));
        List<Object> codes = (List<Object>) errSpec.get("codes");
        assertEquals(162, codes.size());
        for (Object item : codes) {
            Map<String, Object> entry = (Map<String, Object>) item;
            int code = ((Number) entry.get("code")).intValue();
            String name = (String) entry.get("name");
            int httpStatus = ((Number) entry.get("http_status")).intValue();
            boolean retryable = (Boolean) entry.get("retryable");
            String body = "CoordinatorDB::Exception [code=" + code + " name=" + name + "]: synthetic error";
            SQLException ex = CoordinatorExceptions.fromHttpError(httpStatus, body);
            assertEquals(code, ex.getErrorCode(), "parsed error code for " + name);
            assertEquals(name, CoordinatorException.errorName(ex), "parsed error name for " + name);
            assertEquals("synthetic error", CoordinatorException.serverMessage(ex), "parsed server message for " + name);
            assertEquals(retryable, CoordinatorException.isRetryable(ex), "retryable flag for " + name);
            assertEquals(ErrorSubtype.classifyServerError(code, httpStatus), CoordinatorException.errorSubtype(ex),
                    "error subtype for " + name);
            assertTrue(ex.getMessage().contains(name), "message contains " + name);
        }

        Map<String, Object> fmtSpec = (Map<String, Object>) parseJson(loadSpec("formats.json"));
        List<Object> formats = (List<Object>) fmtSpec.get("formats");
        assertEquals(23, formats.size());
        boolean hasChart = false;
        for (Object item : formats) {
            Map<String, Object> entry = (Map<String, Object>) item;
            if ("chart".equals(entry.get("name"))) {
                hasChart = true;
                assertEquals(Boolean.FALSE, entry.get("is_input"));
                assertEquals(Boolean.TRUE, entry.get("is_output"));
            }
        }
        assertTrue(hasChart, "formats.json should include v2.0 chart output format");
    }

    @Test
    void specResourcesStayInSyncWithCanonicalSpecWhenPresent() throws Exception {
        Path upstream = Path.of("..", "coordinatordb-go", "spec");
        if (!Files.isDirectory(upstream)) {
            return;
        }
        for (String name : List.of("conformance.json", "error_codes.json", "formats.json")) {
            String local = loadSpec(name);
            String canonical = Files.readString(upstream.resolve(name), StandardCharsets.UTF_8);
            assertEquals(canonical, local, "src/test/resources/spec/" + name + " drifted from ../coordinatordb-go/spec/" + name);
        }
    }

    private static String toJdbcUrl(String dsn) {
        if (dsn.startsWith("coordinatordb://") || dsn.startsWith("coordinatordb+http://") || dsn.startsWith("coordinatordb+https://")) {
            return "jdbc:" + dsn;
        }
        if (dsn.startsWith("http://") || dsn.startsWith("https://")) {
            return "jdbc:coordinatordb:" + dsn;
        }
        return "jdbc:" + dsn;
    }

    private static String stripBrackets(String host) {
        if (host.startsWith("[") && host.endsWith("]")) {
            return host.substring(1, host.length() - 1);
        }
        return host;
    }

    private static String loadSpec(String filename) throws Exception {
        try (InputStream in = CoordinatorContractConformanceTest.class.getResourceAsStream("/spec/" + filename)) {
            assertNotNull(in, "Missing test resource /spec/" + filename);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    // Minimal zero-dependency RFC 8259 JSON parser for test-only conformance vectors.
    private static Object parseJson(String src) {
        return new MiniJsonParser(src).parseValue();
    }

    private static final class MiniJsonParser {
        private final String s;
        private int pos;

        MiniJsonParser(String s) {
            this.s = s;
        }

        Object parseValue() {
            skipWs();
            char c = s.charAt(pos);
            if (c == '{') return parseObject();
            if (c == '[') return parseArray();
            if (c == '"') return parseString();
            if (c == 't') { pos += 4; return Boolean.TRUE; }
            if (c == 'f') { pos += 5; return Boolean.FALSE; }
            if (c == 'n') { pos += 4; return null; }
            return parseNumber();
        }

        private Map<String, Object> parseObject() {
            pos++; // '{'
            Map<String, Object> map = new LinkedHashMap<>();
            skipWs();
            if (s.charAt(pos) == '}') {
                pos++;
                return map;
            }
            while (true) {
                skipWs();
                String key = parseString();
                skipWs();
                if (s.charAt(pos++) != ':') throw new IllegalArgumentException("Expected ':' at " + pos);
                Object val = parseValue();
                map.put(key, val);
                skipWs();
                char next = s.charAt(pos++);
                if (next == '}') break;
                if (next != ',') throw new IllegalArgumentException("Expected ',' or '}' at " + pos);
            }
            return map;
        }

        private List<Object> parseArray() {
            pos++; // '['
            List<Object> list = new ArrayList<>();
            skipWs();
            if (s.charAt(pos) == ']') {
                pos++;
                return list;
            }
            while (true) {
                list.add(parseValue());
                skipWs();
                char next = s.charAt(pos++);
                if (next == ']') break;
                if (next != ',') throw new IllegalArgumentException("Expected ',' or ']' at " + pos);
            }
            return list;
        }

        private String parseString() {
            pos++; // '"'
            StringBuilder sb = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') return sb.toString();
                if (c == '\\') {
                    char esc = s.charAt(pos++);
                    switch (esc) {
                        case '"': sb.append('"'); break;
                        case '\\': sb.append('\\'); break;
                        case '/': sb.append('/'); break;
                        case 'b': sb.append('\b'); break;
                        case 'f': sb.append('\f'); break;
                        case 'n': sb.append('\n'); break;
                        case 'r': sb.append('\r'); break;
                        case 't': sb.append('\t'); break;
                        case 'u':
                            sb.append((char) Integer.parseInt(s.substring(pos, pos + 4), 16));
                            pos += 4;
                            break;
                        default:
                            throw new IllegalArgumentException("Invalid JSON escape \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        private Number parseNumber() {
            int start = pos;
            if (s.charAt(pos) == '-') pos++;
            while (pos < s.length() && Character.isDigit(s.charAt(pos))) pos++;
            boolean isFloat = false;
            if (pos < s.length() && s.charAt(pos) == '.') {
                isFloat = true;
                pos++;
                while (pos < s.length() && Character.isDigit(s.charAt(pos))) pos++;
            }
            if (pos < s.length() && (s.charAt(pos) == 'e' || s.charAt(pos) == 'E')) {
                isFloat = true;
                pos++;
                if (pos < s.length() && (s.charAt(pos) == '+' || s.charAt(pos) == '-')) pos++;
                while (pos < s.length() && Character.isDigit(s.charAt(pos))) pos++;
            }
            String num = s.substring(start, pos);
            return isFloat ? Double.valueOf(num) : Long.valueOf(num);
        }

        private void skipWs() {
            while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) pos++;
        }
    }
}
