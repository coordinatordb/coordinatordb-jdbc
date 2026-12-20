package com.coordinatordb.jdbc;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Quote- and comment-aware SQL helpers for CoordinatorDB's HTTP SQL interface.
 */
final class SqlUtils {

    static final String TSV_WITH_TYPES_FORMAT = "tsv_with_column_names_and_types";

    private static final Set<String> RESULT_KEYWORDS = Set.of(
            "SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "EXISTS", "VALUES", "TABLE", "EXECUTE", "CALL"
    );

    private static final Set<String> READ_ONLY_KEYWORDS = Set.of(
            "SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "EXISTS", "VALUES", "TABLE"
    );

    private static final DateTimeFormatter DATE_FMT = DateTimeFormatter.ISO_LOCAL_DATE;
    private static final DateTimeFormatter TIME_SEC_FMT = DateTimeFormatter.ofPattern("HH:mm:ss", Locale.ROOT);
    private static final DateTimeFormatter TIMESTAMP_SEC_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT);
    private static final LocalDate MIN_DATE = LocalDate.of(1970, 1, 1);
    private static final LocalDate MAX_DATE = LocalDate.of(2149, 6, 6);
    private static final LocalDateTime MIN_DATETIME = LocalDateTime.of(1970, 1, 1, 0, 0, 0);
    private static final LocalDateTime MAX_DATETIME = LocalDateTime.of(2106, 2, 7, 6, 28, 15);

    private static final BigInteger MIN_INT64 = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger MAX_INT64 = BigInteger.valueOf(Long.MAX_VALUE);
    private static final BigInteger MAX_UINT64 = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
    private static final BigInteger MIN_INT128 = BigInteger.ONE.shiftLeft(127).negate();
    private static final BigInteger MAX_INT128 = BigInteger.ONE.shiftLeft(127).subtract(BigInteger.ONE);
    private static final BigInteger MAX_UINT128 = BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE);

    private SqlUtils() {
    }

    /**
     * Extract the first SQL keyword outside leading whitespace and comments, upper-cased.
     */
    static String leadingKeyword(String sql) {
        if (sql == null) {
            return "";
        }
        int len = sql.length();
        int i = skipWhitespaceAndComments(sql, 0, len);
        if (i >= len) {
            return "";
        }
        // Handle parenthesized SELECT like "(SELECT 1) UNION ALL (SELECT 2)"
        if (sql.charAt(i) == '(') {
            int inner = skipWhitespaceAndComments(sql, i + 1, len);
            String innerKw = readWord(sql, inner, len);
            if (!innerKw.isEmpty()) {
                return innerKw.toUpperCase(Locale.ROOT);
            }
        }
        return readWord(sql, i, len).toUpperCase(Locale.ROOT);
    }

    /**
     * Returns {@code true} if the statement produces a tabular result set and can safely
     * take a trailing {@code FORMAT tsv_with_column_names_and_types} clause.
     */
    static boolean isResultQuery(String sql) {
        String kw = leadingKeyword(sql);
        if (kw.isEmpty()) {
            return false;
        }
        if ("WITH".equals(kw)) {
            // CTEs can precede SELECT or INSERT/DELETE/UPDATE; check for top-level INSERT/UPDATE/DELETE.
            if (!containsTopLevelDmlAfterWith(sql)) {
                return true;
            }
            return containsTopLevelKeyword(sql, "RETURNING");
        }
        if ("INSERT".equals(kw) || "REPLACE".equals(kw) || "UPDATE".equals(kw) || "DELETE".equals(kw) || "MERGE".equals(kw)) {
            return containsTopLevelKeyword(sql, "RETURNING");
        }
        return RESULT_KEYWORDS.contains(kw);
    }

    /**
     * Returns {@code true} if the statement is safe to send via HTTP {@code GET} (read-only mode).
     */
    static boolean isReadOnlyQuery(String sql) {
        String kw = leadingKeyword(sql);
        if (kw.isEmpty()) {
            return false;
        }
        if ("WITH".equals(kw)) {
            return !containsTopLevelDmlAfterWith(sql);
        }
        return READ_ONLY_KEYWORDS.contains(kw);
    }

    /**
     * If {@code sql} is a {@code USE <database>} statement, returns the target database name;
     * otherwise returns {@code null}.
     */
    static String parseUseDatabase(String sql) {
        if (sql == null) {
            return null;
        }
        int len = sql.length();
        int i = skipWhitespaceAndComments(sql, 0, len);
        String kw = readWord(sql, i, len);
        if (!"USE".equalsIgnoreCase(kw)) {
            return null;
        }
        i = skipWhitespaceAndComments(sql, i + kw.length(), len);
        if (i >= len) {
            return null;
        }
        String dbName;
        char quote = sql.charAt(i);
        if (quote == '`' || quote == '"') {
            int end = i + 1;
            StringBuilder sb = new StringBuilder();
            while (end < len) {
                char c = sql.charAt(end);
                if (c == '\\' && end + 1 < len) {
                    sb.append(sql.charAt(end + 1));
                    end += 2;
                    continue;
                }
                if (c == quote) {
                    if (end + 1 < len && sql.charAt(end + 1) == quote) {
                        sb.append(quote);
                        end += 2;
                        continue;
                    }
                    end++;
                    break;
                }
                sb.append(c);
                end++;
            }
            dbName = sb.toString();
            i = end;
        } else {
            int start = i;
            while (i < len && !Character.isWhitespace(sql.charAt(i)) && sql.charAt(i) != ';') {
                i++;
            }
            dbName = sql.substring(start, i);
        }

        i = skipWhitespaceAndComments(sql, i, len);
        while (i < len && sql.charAt(i) == ';') {
            i = skipWhitespaceAndComments(sql, i + 1, len);
        }
        if (i < len || dbName.isEmpty()) {
            return null;
        }
        return dbName;
    }

    /**
     * Returns {@code true} if the SQL statement already ends with a {@code FORMAT <identifier>} clause.
     * Avoids false positives on table aliases like {@code SELECT * FROM format t}.
     */
    static boolean hasTrailingFormatClause(String sql) {
        List<String> tokens = extractTrailingWordTokens(sql);
        if (tokens.size() < 2) {
            return false;
        }
        String secondLast = tokens.get(tokens.size() - 2);
        if (!"FORMAT".equalsIgnoreCase(secondLast)) {
            return false;
        }
        if (tokens.size() >= 3) {
            String prev = tokens.get(tokens.size() - 3).toUpperCase(Locale.ROOT);
            if ("FROM".equals(prev) || "JOIN".equals(prev) || "INTO".equals(prev)
                    || "TABLE".equals(prev) || "SELECT".equals(prev) || ",".equals(prev)) {
                return false;
            }
        }
        String name = tokens.get(tokens.size() - 1);
        return !name.isEmpty() && isWordStart(name.charAt(0));
    }

    /**
     * Prepares a SQL statement for execution over CoordinatorDB HTTP API:
     * appends {@code \nFORMAT tsv_with_column_names_and_types} to result-producing statements
     * that do not already declare an explicit {@code FORMAT}.
     */
    static String prepareForTsvWithTypes(String sql) {
        if (sql == null) {
            return "";
        }
        if (!isResultQuery(sql) || hasTrailingFormatClause(sql)) {
            return sql;
        }
        String stripped = stripTrailingSemicolons(sql);
        return stripped + "\nFORMAT " + TSV_WITH_TYPES_FORMAT;
    }

    /**
     * Strips trailing semicolons (and trailing whitespace/comments after them) from a SQL string.
     */
    static String stripTrailingSemicolons(String sql) {
        if (sql == null) {
            return "";
        }
        // Scan tokens to find the end of the last non-semicolon token.
        int len = sql.length();
        int i = 0;
        int lastNonSemicolonEnd = 0;
        while (i < len) {
            int next = skipWhitespaceAndComments(sql, i, len);
            if (next >= len) {
                break;
            }
            char c = sql.charAt(next);
            if (c == ';') {
                i = next + 1;
                continue;
            }
            i = advanceOneToken(sql, next, len);
            lastNonSemicolonEnd = i;
        }
        return sql.substring(0, lastNonSemicolonEnd);
    }

    /**
     * Split SQL into static segments separated by unquoted, uncommented {@code ?} JDBC placeholders.
     * Returned list always has {@code placeholderCount + 1} elements.
     */
    static List<String> splitPlaceholders(String sql) {
        List<String> parts = new ArrayList<>();
        if (sql == null) {
            parts.add("");
            return parts;
        }
        int len = sql.length();
        int segmentStart = 0;
        int i = 0;
        while (i < len) {
            char c = sql.charAt(i);
            if (c == '-' && i + 1 < len && sql.charAt(i + 1) == '-') {
                i = skipLineComment(sql, i + 2, len);
            } else if (c == '#' && i + 1 < len && (sql.charAt(i + 1) == '!' || sql.charAt(i + 1) == ' ')) {
                i = skipLineComment(sql, i + 2, len);
            } else if (c == '/' && i + 1 < len && sql.charAt(i + 1) == '*') {
                i = skipBlockComment(sql, i + 2, len);
            } else if (c == '\'' || c == '"' || c == '`') {
                i = skipQuoted(sql, i, len, c);
            } else if (c == '$') {
                int tagEnd = matchDollarTag(sql, i, len);
                if (tagEnd > 0) {
                    i = skipDollarQuoted(sql, i, tagEnd, len);
                } else {
                    i++;
                }
            } else if (c == '?') {
                parts.add(sql.substring(segmentStart, i));
                i++;
                segmentStart = i;
            } else {
                i++;
            }
        }
        parts.add(sql.substring(segmentStart));
        return parts;
    }

    /**
     * Format a bound JDBC parameter value as a safe CoordinatorDB SQL literal.
     */
    static String formatLiteral(Object value) throws SQLException {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof Boolean) {
            return ((Boolean) value) ? "true" : "false";
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer
                || value instanceof Long) {
            return value.toString();
        }
        if (value instanceof BigInteger) {
            return formatBigIntegerLiteral((BigInteger) value);
        }
        if (value instanceof Float) {
            float f = (Float) value;
            if (Float.isNaN(f)) {
                return "CAST('nan' AS Float32)";
            }
            if (Float.isInfinite(f)) {
                return f > 0 ? "CAST('inf' AS Float32)" : "CAST('-inf' AS Float32)";
            }
            return Float.toString(f);
        }
        if (value instanceof Double) {
            double d = (Double) value;
            if (Double.isNaN(d)) {
                return "CAST('nan' AS Float64)";
            }
            if (Double.isInfinite(d)) {
                return d > 0 ? "CAST('inf' AS Float64)" : "CAST('-inf' AS Float64)";
            }
            return Double.toString(d);
        }
        if (value instanceof BigDecimal) {
            return formatDecimalLiteral((BigDecimal) value);
        }
        if (value instanceof Date) {
            return formatLocalDate(((Date) value).toLocalDate());
        }
        if (value instanceof LocalDate) {
            return formatLocalDate((LocalDate) value);
        }
        if (value instanceof Time) {
            Time t = (Time) value;
            long ms = Math.floorMod(t.getTime(), 1000L);
            if (ms == 0) {
                return "CAST('" + t.toLocalTime().format(TIME_SEC_FMT) + "' AS Time)";
            }
            String frac = String.format(Locale.ROOT, "%03d", ms);
            return "CAST('" + t.toLocalTime().format(TIME_SEC_FMT) + "." + frac + "' AS Time64(3))";
        }
        if (value instanceof LocalTime) {
            LocalTime lt = (LocalTime) value;
            int nanos = lt.getNano();
            if (nanos == 0) {
                return "CAST('" + lt.format(TIME_SEC_FMT) + "' AS Time)";
            }
            if (nanos % 1_000 == 0) {
                String frac = formatFractionalNanos(nanos, 6);
                return "CAST('" + lt.format(TIME_SEC_FMT) + "." + frac + "' AS Time64(6))";
            }
            String frac = formatFractionalNanos(nanos, 9);
            return "CAST('" + lt.format(TIME_SEC_FMT) + "." + frac + "' AS Time64(9))";
        }
        if (value instanceof Timestamp) {
            return formatLocalDateTime(((Timestamp) value).toLocalDateTime());
        }
        if (value instanceof LocalDateTime) {
            return formatLocalDateTime((LocalDateTime) value);
        }
        if (value instanceof OffsetDateTime) {
            return formatInstant(((OffsetDateTime) value).toInstant());
        }
        if (value instanceof ZonedDateTime) {
            return formatInstant(((ZonedDateTime) value).toInstant());
        }
        if (value instanceof Instant) {
            return formatInstant((Instant) value);
        }
        if (value instanceof UUID) {
            return "to_uuid('" + value + "')";
        }
        if (value instanceof byte[]) {
            return formatByteArray((byte[]) value);
        }
        if (value instanceof Collection<?>) {
            return formatCollectionLiteral((Collection<?>) value);
        }
        if (value instanceof Object[]) {
            return formatArrayLiteral((Object[]) value);
        }
        if (value instanceof Map<?, ?>) {
            return formatMapLiteral((Map<?, ?>) value);
        }
        if (value instanceof CharSequence) {
            return quoteSqlString(value.toString());
        }
        if (value instanceof Character) {
            return quoteSqlString(value.toString());
        }
        return quoteSqlString(value.toString());
    }

    private static String formatBigIntegerLiteral(BigInteger n) {
        if ((n.compareTo(MIN_INT64) >= 0 && n.compareTo(MAX_INT64) <= 0)
                || (n.signum() >= 0 && n.compareTo(MAX_UINT64) <= 0)) {
            return n.toString();
        }
        String s = n.toString();
        if (n.signum() < 0) {
            return n.compareTo(MIN_INT128) >= 0 ? "to_int128('" + s + "')" : "to_int256('" + s + "')";
        }
        if (n.compareTo(MAX_INT128) <= 0) {
            return "to_int128('" + s + "')";
        }
        if (n.compareTo(MAX_UINT128) <= 0) {
            return "to_uint128('" + s + "')";
        }
        return "to_uint256('" + s + "')";
    }

    private static String formatLocalDate(LocalDate d) {
        if (d.isBefore(MIN_DATE) || d.isAfter(MAX_DATE)) {
            return "to_date32('" + d.format(DATE_FMT) + "')";
        }
        return "to_date('" + d.format(DATE_FMT) + "')";
    }

    private static String formatDecimalLiteral(BigDecimal bd) {
        String plain = bd.toPlainString();
        int digits = 0;
        int scale = 0;
        boolean afterDot = false;
        for (int i = 0; i < plain.length(); i++) {
            char c = plain.charAt(i);
            if (c == '.') {
                afterDot = true;
            } else if (c >= '0' && c <= '9') {
                digits++;
                if (afterDot) {
                    scale++;
                }
            }
        }
        // Bare fractional literals in CoordinatorDB SQL are parsed as Float64, which
        // truncates values like 19.99 -> 19.98 when stored in Decimal columns. Always
        // preserve exact precision via CAST('...' AS Decimal(p, s)) for fractional values
        // or integers exceeding 15 digits.
        if (scale == 0 && digits <= 15) {
            return plain;
        }
        int prec = Math.max(digits, scale + 1);
        return "CAST('" + plain + "' AS Decimal(" + prec + ", " + scale + "))";
    }

    private static String formatCollectionLiteral(Collection<?> col) throws SQLException {
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (Object elem : col) {
            if (!first) {
                sb.append(", ");
            }
            sb.append(formatLiteral(elem));
            first = false;
        }
        sb.append(']');
        return sb.toString();
    }

    private static String formatArrayLiteral(Object[] arr) throws SQLException {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < arr.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(formatLiteral(arr[i]));
        }
        sb.append(']');
        return sb.toString();
    }

    private static String formatMapLiteral(Map<?, ?> map) throws SQLException {
        if (map.isEmpty()) {
            return "map()";
        }
        List<String[]> pairs = new ArrayList<>(map.size());
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            pairs.add(new String[]{formatLiteral(entry.getKey()), formatLiteral(entry.getValue())});
        }
        pairs.sort(Comparator.comparing(a -> a[0]));
        StringBuilder sb = new StringBuilder("map(");
        for (int i = 0; i < pairs.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(pairs.get(i)[0]).append(", ").append(pairs.get(i)[1]);
        }
        sb.append(')');
        return sb.toString();
    }

    /**
     * Quote and escape a string as a CoordinatorDB single-quoted SQL string literal.
     */
    static String quoteSqlString(String text) {
        if (text == null) {
            return "NULL";
        }
        StringBuilder sb = new StringBuilder(text.length() + 2);
        sb.append('\'');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '\0':
                    sb.append("\\0");
                    break;
                case '\b':
                    sb.append("\\b");
                    break;
                case '\f':
                    sb.append("\\f");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\'':
                    sb.append("\\'");
                    break;
                default:
                    sb.append(c);
                    break;
            }
        }
        sb.append('\'');
        return sb.toString();
    }

    /**
     * Quote a JDBC {@code LIKE} pattern for CoordinatorDB SQL.
     * Note: JDBC patterns already use {@code '\'} as the search-string escape character,
     * so {@code '\_'} and {@code '\%'} must stay intact while single quotes and control
     * characters are safely escaped.
     */
    static String quoteLikePattern(String pattern) {
        StringBuilder sb = new StringBuilder(pattern.length() + 2);
        sb.append('\'');
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '\\' && i + 1 < pattern.length()) {
                char next = pattern.charAt(i + 1);
                if (next == '_' || next == '%') {
                    sb.append('\\').append(next);
                    i++;
                    continue;
                }
                if (next == '\\') {
                    sb.append("\\\\");
                    i++;
                    continue;
                }
            }
            switch (c) {
                case '\0':
                    sb.append("\\0");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                case '\'':
                    sb.append("\\'");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                default:
                    sb.append(c);
                    break;
            }
        }
        sb.append('\'');
        return sb.toString();
    }

    private static String formatLocalDateTime(LocalDateTime ldt) {
        String base = ldt.format(TIMESTAMP_SEC_FMT);
        int nanos = ldt.getNano();
        if (nanos == 0) {
            if (ldt.isBefore(MIN_DATETIME) || ldt.isAfter(MAX_DATETIME)) {
                return "CAST('" + base + "' AS DateTime64(0, 'UTC'))";
            }
            return "CAST('" + base + "' AS DateTime('UTC'))";
        }
        if (nanos % 1_000 == 0) {
            return "CAST('" + base + "." + formatFractionalNanos(nanos, 6) + "' AS DateTime64(6, 'UTC'))";
        }
        return "CAST('" + base + "." + formatFractionalNanos(nanos, 9) + "' AS DateTime64(9, 'UTC'))";
    }

    private static String formatInstant(Instant instant) {
        return formatLocalDateTime(LocalDateTime.ofInstant(instant, ZoneId.of("UTC")));
    }

    private static String formatFractionalNanos(int nanos, int digits) {
        String full = String.format(Locale.ROOT, "%09d", nanos);
        return full.substring(0, digits);
    }

    private static String formatByteArray(byte[] bytes) {
        StringBuilder hex = new StringBuilder(bytes.length * 2 + 15);
        hex.append("hex_decode('");
        for (byte b : bytes) {
            hex.append(Character.forDigit((b >>> 4) & 0xF, 16));
            hex.append(Character.forDigit(b & 0xF, 16));
        }
        hex.append("')");
        return hex.toString();
    }

    private static boolean containsTopLevelDmlAfterWith(String sql) {
        int len = sql.length();
        int i = 0;
        int depth = 0;
        while (i < len) {
            i = skipWhitespaceAndComments(sql, i, len);
            if (i >= len) {
                break;
            }
            char c = sql.charAt(i);
            if (c == '\'' || c == '"' || c == '`') {
                i = skipQuoted(sql, i, len, c);
            } else if (c == '$') {
                int tagEnd = matchDollarTag(sql, i, len);
                if (tagEnd > 0) {
                    i = skipDollarQuoted(sql, i, tagEnd, len);
                } else {
                    i++;
                }
            } else if (c == '(') {
                depth++;
                i++;
            } else if (c == ')') {
                depth = Math.max(0, depth - 1);
                i++;
            } else if (isWordStart(c)) {
                String word = readWord(sql, i, len);
                if (depth == 0) {
                    String up = word.toUpperCase(Locale.ROOT);
                    if ("INSERT".equals(up) || "UPDATE".equals(up) || "DELETE".equals(up) || "MERGE".equals(up)) {
                        return true;
                    }
                    if ("SELECT".equals(up)) {
                        return false;
                    }
                }
                i += word.length();
            } else {
                i++;
            }
        }
        return false;
    }

    private static boolean containsTopLevelKeyword(String sql, String targetUpper) {
        int len = sql.length();
        int i = 0;
        int depth = 0;
        while (i < len) {
            i = skipWhitespaceAndComments(sql, i, len);
            if (i >= len) {
                break;
            }
            char c = sql.charAt(i);
            if (c == '\'' || c == '"' || c == '`') {
                i = skipQuoted(sql, i, len, c);
            } else if (c == '$') {
                int tagEnd = matchDollarTag(sql, i, len);
                if (tagEnd > 0) {
                    i = skipDollarQuoted(sql, i, tagEnd, len);
                } else {
                    i++;
                }
            } else if (c == '(') {
                depth++;
                i++;
            } else if (c == ')') {
                depth = Math.max(0, depth - 1);
                i++;
            } else if (isWordStart(c)) {
                String word = readWord(sql, i, len);
                if (depth == 0 && targetUpper.equalsIgnoreCase(word)) {
                    return true;
                }
                i += word.length();
            } else {
                i++;
            }
        }
        return false;
    }

    private static List<String> extractTrailingWordTokens(String sql) {
        List<String> tokens = new ArrayList<>();
        if (sql == null) {
            return tokens;
        }
        int len = sql.length();
        int i = 0;
        int depth = 0;
        while (i < len) {
            i = skipWhitespaceAndComments(sql, i, len);
            if (i >= len) {
                break;
            }
            char c = sql.charAt(i);
            if (c == ';') {
                i++;
                continue;
            }
            if (c == '(') {
                depth++;
                if (depth == 1) {
                    tokens.add("(");
                }
                i++;
            } else if (c == ')') {
                depth = Math.max(0, depth - 1);
                if (depth == 0) {
                    tokens.add(")");
                }
                i++;
            } else if (c == '\'' || c == '"' || c == '`') {
                int end = skipQuoted(sql, i, len, c);
                if (depth == 0) {
                    tokens.add(sql.substring(i, end));
                }
                i = end;
            } else if (c == '$') {
                int tagEnd = matchDollarTag(sql, i, len);
                if (tagEnd > 0) {
                    int end = skipDollarQuoted(sql, i, tagEnd, len);
                    if (depth == 0) {
                        tokens.add(sql.substring(i, end));
                    }
                    i = end;
                } else {
                    if (depth == 0) {
                        tokens.add("$");
                    }
                    i++;
                }
            } else if (isWordStart(c)) {
                String word = readWord(sql, i, len);
                if (depth == 0) {
                    tokens.add(word);
                }
                i += word.length();
            } else {
                if (depth == 0) {
                    tokens.add(String.valueOf(c));
                }
                i++;
            }
        }
        return tokens;
    }

    private static int advanceOneToken(String sql, int i, int len) {
        char c = sql.charAt(i);
        if (c == '\'' || c == '"' || c == '`') {
            return skipQuoted(sql, i, len, c);
        }
        if (c == '$') {
            int tagEnd = matchDollarTag(sql, i, len);
            if (tagEnd > 0) {
                return skipDollarQuoted(sql, i, tagEnd, len);
            }
        }
        if (isWordStart(c)) {
            int end = i + 1;
            while (end < len && isWordPart(sql.charAt(end))) {
                end++;
            }
            return end;
        }
        return i + 1;
    }

    private static int skipWhitespaceAndComments(String sql, int i, int len) {
        while (i < len) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
            } else if (c == '-' && i + 1 < len && sql.charAt(i + 1) == '-') {
                i = skipLineComment(sql, i + 2, len);
            } else if (c == '#' && i + 1 < len && (sql.charAt(i + 1) == '!' || sql.charAt(i + 1) == ' ')) {
                i = skipLineComment(sql, i + 2, len);
            } else if (c == '/' && i + 1 < len && sql.charAt(i + 1) == '*') {
                i = skipBlockComment(sql, i + 2, len);
            } else {
                break;
            }
        }
        return i;
    }

    private static int skipLineComment(String sql, int i, int len) {
        while (i < len && sql.charAt(i) != '\n') {
            i++;
        }
        return i;
    }

    private static int skipBlockComment(String sql, int i, int len) {
        int depth = 1;
        while (i + 1 < len) {
            if (sql.charAt(i) == '/' && sql.charAt(i + 1) == '*') {
                depth++;
                i += 2;
                continue;
            }
            if (sql.charAt(i) == '*' && sql.charAt(i + 1) == '/') {
                depth--;
                i += 2;
                if (depth == 0) {
                    return i;
                }
                continue;
            }
            i++;
        }
        return len;
    }

    private static int matchDollarTag(String sql, int start, int len) {
        if (start >= len || sql.charAt(start) != '$') {
            return 0;
        }
        int i = start + 1;
        while (i < len && isWordPart(sql.charAt(i))) {
            i++;
        }
        if (i < len && sql.charAt(i) == '$') {
            return i + 1;
        }
        return 0;
    }

    private static int skipDollarQuoted(String sql, int start, int tagEnd, int len) {
        String tag = sql.substring(start, tagEnd);
        int idx = sql.indexOf(tag, tagEnd);
        if (idx >= 0) {
            return idx + tag.length();
        }
        return len;
    }

    private static int skipQuoted(String sql, int start, int len, char quote) {
        int i = start + 1;
        while (i < len) {
            char c = sql.charAt(i);
            // CoordinatorDB's lexer interprets backslash escapes in single-quoted
            // strings as well as double-quoted and backtick-quoted identifiers.
            if (c == '\\' && i + 1 < len) {
                i += 2;
                continue;
            }
            if (c == quote) {
                if (i + 1 < len && sql.charAt(i + 1) == quote) {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return len;
    }

    private static String readWord(String sql, int start, int len) {
        if (start >= len || !isWordStart(sql.charAt(start))) {
            return "";
        }
        int end = start + 1;
        while (end < len && isWordPart(sql.charAt(end))) {
            end++;
        }
        return sql.substring(start, end);
    }

    /**
     * Quotes a SQL identifier safely using double quotes for CoordinatorDB statements
     * such as {@code SAVEPOINT}, {@code USE}, and {@code RELEASE SAVEPOINT}.
     * Escapes both backslashes and double quotes because CoordinatorDB's lexer interprets
     * backslash escapes inside {@code "..."} identifiers.
     */
    static String quoteIdentifier(String identifier) {
        if (identifier == null || identifier.isEmpty()) {
            return "\"\"";
        }
        return "\"" + identifier.replace("\\", "\\\\").replace("\"", "\"\"") + "\"";
    }

    /**
     * Returns {@code true} if the leading keyword starts a transaction-control statement
     * ({@code BEGIN}, {@code START}, {@code COMMIT}, {@code ROLLBACK}).
     */
    static boolean isTransactionBoundary(String sql) {
        String kw = leadingKeyword(sql);
        return "BEGIN".equals(kw) || "START".equals(kw) || "COMMIT".equals(kw) || "ROLLBACK".equals(kw);
    }

    private static boolean isWordStart(char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_';
    }

    private static boolean isWordPart(char c) {
        return isWordStart(c) || (c >= '0' && c <= '9');
    }
}
