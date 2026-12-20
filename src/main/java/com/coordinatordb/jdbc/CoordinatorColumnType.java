package com.coordinatordb.jdbc;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.ZoneId;
import java.util.Locale;
import java.util.UUID;

/**
 * Parsed metadata for a CoordinatorDB SQL column type (as emitted by {@code tsv_with_column_names_and_types}
 * or stored in {@code system.column_catalog.data_type}).
 */
final class CoordinatorColumnType {

    private final String rawTypeName;
    private final String baseTypeName;
    private final boolean nullable;
    private final boolean stringTsvValue;
    private final int jdbcType;
    private final String javaClassName;
    private final int precision;
    private final int scale;
    private final int displaySize;
    private final boolean signed;
    private final ZoneId timezone;

    private CoordinatorColumnType(
            String rawTypeName,
            String baseTypeName,
            boolean nullable,
            boolean stringTsvValue,
            int jdbcType,
            String javaClassName,
            int precision,
            int scale,
            int displaySize,
            boolean signed,
            ZoneId timezone
    ) {
        this.rawTypeName = rawTypeName;
        this.baseTypeName = baseTypeName;
        this.nullable = nullable;
        this.stringTsvValue = stringTsvValue;
        this.jdbcType = jdbcType;
        this.javaClassName = javaClassName;
        this.precision = precision;
        this.scale = scale;
        this.displaySize = displaySize;
        this.signed = signed;
        this.timezone = timezone;
    }

    static CoordinatorColumnType parse(String rawType) {
        String original = rawType == null ? "String" : rawType.trim();
        String current = original;
        boolean nullable = false;

        // Unwrap Nullable(...), LowCardinality(...), and SimpleAggregateFunction(fn, T) wrappers.
        while (true) {
            if (hasWrapper(current, "Nullable")) {
                nullable = true;
                current = unwrap(current);
            } else if (hasWrapper(current, "LowCardinality")) {
                current = unwrap(current);
            } else if (hasWrapper(current, "SimpleAggregateFunction")) {
                String inner = unwrap(current);
                int comma = findLastTopLevelComma(inner);
                if (comma >= 0) {
                    current = inner.substring(comma + 1).trim();
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        String family = extractFamilyName(current);
        String args = extractArgs(current);
        String upper = family.toUpperCase(Locale.ROOT);

        switch (upper) {
            case "NOTHING":
                return new CoordinatorColumnType(original, "Nothing", true, false,
                        Types.NULL, Object.class.getName(), 0, 0, 4, false, null);
            case "BOOL":
            case "BOOLEAN":
                return new CoordinatorColumnType(original, "Bool", nullable, false,
                        Types.BOOLEAN, Boolean.class.getName(), 1, 0, 5, false, null);
            case "INT8":
                return new CoordinatorColumnType(original, "Int8", nullable, false,
                        Types.TINYINT, Byte.class.getName(), 3, 0, 4, true, null);
            case "INT16":
                return new CoordinatorColumnType(original, "Int16", nullable, false,
                        Types.SMALLINT, Short.class.getName(), 5, 0, 6, true, null);
            case "INT32":
                return new CoordinatorColumnType(original, "Int32", nullable, false,
                        Types.INTEGER, Integer.class.getName(), 10, 0, 11, true, null);
            case "INT64":
                return new CoordinatorColumnType(original, "Int64", nullable, false,
                        Types.BIGINT, Long.class.getName(), 19, 0, 20, true, null);
            case "INT128":
                return new CoordinatorColumnType(original, "Int128", nullable, false,
                        Types.NUMERIC, BigInteger.class.getName(), 39, 0, 40, true, null);
            case "INT256":
                return new CoordinatorColumnType(original, "Int256", nullable, false,
                        Types.NUMERIC, BigInteger.class.getName(), 77, 0, 78, true, null);
            case "UINT8":
                return new CoordinatorColumnType(original, "UInt8", nullable, false,
                        Types.SMALLINT, Short.class.getName(), 3, 0, 3, false, null);
            case "UINT16":
                return new CoordinatorColumnType(original, "UInt16", nullable, false,
                        Types.INTEGER, Integer.class.getName(), 5, 0, 5, false, null);
            case "UINT32":
                return new CoordinatorColumnType(original, "UInt32", nullable, false,
                        Types.BIGINT, Long.class.getName(), 10, 0, 10, false, null);
            case "UINT64":
                return new CoordinatorColumnType(original, "UInt64", nullable, false,
                        Types.NUMERIC, BigInteger.class.getName(), 20, 0, 20, false, null);
            case "UINT128":
                return new CoordinatorColumnType(original, "UInt128", nullable, false,
                        Types.NUMERIC, BigInteger.class.getName(), 39, 0, 39, false, null);
            case "UINT256":
                return new CoordinatorColumnType(original, "UInt256", nullable, false,
                        Types.NUMERIC, BigInteger.class.getName(), 78, 0, 78, false, null);
            case "FLOAT16":
            case "BFLOAT16":
            case "FLOAT32":
                return new CoordinatorColumnType(original, family, nullable, false,
                        Types.FLOAT, Float.class.getName(), 7, 0, 15, true, null);
            case "FLOAT64":
                return new CoordinatorColumnType(original, "Float64", nullable, false,
                        Types.DOUBLE, Double.class.getName(), 15, 0, 24, true, null);
            case "DECIMAL": {
                int[] ps = parseDecimalArgs(args);
                int p = ps[0];
                int s = ps[1];
                return new CoordinatorColumnType(original, "Decimal", nullable, false,
                        Types.DECIMAL, BigDecimal.class.getName(), p, s, p + 2, true, null);
            }
            case "STRING":
                return new CoordinatorColumnType(original, "String", nullable, true,
                        Types.VARCHAR, String.class.getName(), 0, 0, 65535, false, null);
            case "FIXEDSTRING": {
                int len = parseFirstInt(args, 0);
                return new CoordinatorColumnType(original, "FixedString", nullable, true,
                        Types.CHAR, String.class.getName(), len, 0, Math.max(len, 1), false, null);
            }
            case "DATE":
            case "DATE32":
                return new CoordinatorColumnType(original, family, nullable, false,
                        Types.DATE, Date.class.getName(), 10, 0, 10, false, null);
            case "TIME":
                return new CoordinatorColumnType(original, "Time", nullable, false,
                        Types.TIME, Time.class.getName(), 8, 0, 8, false, null);
            case "TIME64": {
                int scale = parseFirstInt(args, 3);
                int size = scale > 0 ? 9 + scale : 8;
                return new CoordinatorColumnType(original, "Time64", nullable, false,
                        Types.TIME, Time.class.getName(), size, scale, size, false, null);
            }
            case "DATETIME": {
                ZoneId tz = parseTimezoneArg(args, 0);
                return new CoordinatorColumnType(original, "DateTime", nullable, false,
                        tz != null ? Types.TIMESTAMP_WITH_TIMEZONE : Types.TIMESTAMP,
                        Timestamp.class.getName(), 19, 0, 19, false, tz);
            }
            case "DATETIME64": {
                int scale = parseFirstInt(args, 3);
                ZoneId tz = parseTimezoneArg(args, 1);
                int size = scale > 0 ? 20 + scale : 19;
                return new CoordinatorColumnType(original, "DateTime64", nullable, false,
                        tz != null ? Types.TIMESTAMP_WITH_TIMEZONE : Types.TIMESTAMP,
                        Timestamp.class.getName(), size, scale, size, false, tz);
            }
            case "UUID":
                return new CoordinatorColumnType(original, "UUID", nullable, false,
                        Types.OTHER, UUID.class.getName(), 36, 0, 36, false, null);
            case "IPV4":
                return new CoordinatorColumnType(original, "IPv4", nullable, false,
                        Types.VARCHAR, String.class.getName(), 15, 0, 15, false, null);
            case "IPV6":
                return new CoordinatorColumnType(original, "IPv6", nullable, false,
                        Types.VARCHAR, String.class.getName(), 39, 0, 39, false, null);
            case "ENUM8":
            case "ENUM16":
                return new CoordinatorColumnType(original, family, nullable, false,
                        Types.VARCHAR, String.class.getName(), 255, 0, 64, false, null);
            case "ARRAY":
                return new CoordinatorColumnType(original, "Array", nullable, false,
                        Types.ARRAY, String.class.getName(), 0, 0, 65535, false, null);
            case "MAP":
            case "TUPLE":
            case "NESTED":
            case "JSON":
            case "VARIANT":
            case "DYNAMIC":
            case "QBIT":
            case "BITMAP":
            case "AGGREGATEFUNCTION":
            case "POINT":
            case "MULTIPOINT":
            case "RING":
            case "POLYGON":
            case "MULTIPOLYGON":
            case "LINESTRING":
            case "MULTILINESTRING":
            case "GEOMETRY":
                return new CoordinatorColumnType(original, family, nullable, false,
                        Types.OTHER, String.class.getName(), 0, 0, 65535, false, null);
            default:
                if (upper.startsWith("INTERVAL")) {
                    return new CoordinatorColumnType(original, family, nullable, false,
                            Types.VARCHAR, String.class.getName(), 32, 0, 32, true, null);
                }
                return new CoordinatorColumnType(original, family, nullable, false,
                        Types.VARCHAR, String.class.getName(), 0, 0, 255, false, null);
        }
    }

    String getRawTypeName() {
        return rawTypeName;
    }

    String getBaseTypeName() {
        return baseTypeName;
    }

    boolean isNullable() {
        return nullable;
    }

    /**
     * Matches {@code coordinator-output/src/tsv.rs::is_string_value} so TSV unescaping
     * mirrors the server's {@code escape_quote} flag exactly.
     */
    boolean isStringTsvValue() {
        return stringTsvValue;
    }

    int getJdbcType() {
        return jdbcType;
    }

    String getJavaClassName() {
        return javaClassName;
    }

    int getPrecision() {
        return precision;
    }

    int getScale() {
        return scale;
    }

    int getDisplaySize() {
        return displaySize;
    }

    boolean isSigned() {
        return signed;
    }

    ZoneId getTimezone() {
        return timezone;
    }

    private static boolean hasWrapper(String type, String wrapper) {
        return type.length() > wrapper.length() + 2
                && type.regionMatches(true, 0, wrapper, 0, wrapper.length())
                && type.charAt(wrapper.length()) == '('
                && type.endsWith(")");
    }

    private static String unwrap(String type) {
        int open = type.indexOf('(');
        return type.substring(open + 1, type.length() - 1).trim();
    }

    private static String extractFamilyName(String type) {
        int open = type.indexOf('(');
        return open < 0 ? type.trim() : type.substring(0, open).trim();
    }

    private static String extractArgs(String type) {
        int open = type.indexOf('(');
        if (open < 0 || !type.endsWith(")")) {
            return "";
        }
        return type.substring(open + 1, type.length() - 1).trim();
    }

    private static int findTopLevelComma(String s) {
        int depth = 0;
        char quote = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (quote != 0) {
                if (c == '\\' && i + 1 < s.length()) {
                    i++;
                } else if (c == quote) {
                    quote = 0;
                }
            } else if (c == '\'' || c == '`' || c == '"') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (depth > 0) {
                    depth--;
                }
            } else if (c == ',' && depth == 0) {
                return i;
            }
        }
        return -1;
    }

    private static int findLastTopLevelComma(String s) {
        int depth = 0;
        char quote = 0;
        int last = -1;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (quote != 0) {
                if (c == '\\' && i + 1 < s.length()) {
                    i++;
                } else if (c == quote) {
                    quote = 0;
                }
                continue;
            }
            if (c == '\'' || c == '`' || c == '"') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (depth > 0) {
                    depth--;
                }
            } else if (c == ',' && depth == 0) {
                last = i;
            }
        }
        return last;
    }

    private static int[] parseDecimalArgs(String args) {
        if (args.isEmpty()) {
            return new int[]{18, 0};
        }
        String[] parts = args.split(",");
        int p = parts.length > 0 ? parseIntSafe(parts[0], 18) : 18;
        int s = parts.length > 1 ? parseIntSafe(parts[1], 0) : 0;
        return new int[]{p, s};
    }

    private static int parseFirstInt(String args, int fallback) {
        if (args.isEmpty()) {
            return fallback;
        }
        int comma = args.indexOf(',');
        String first = comma < 0 ? args : args.substring(0, comma);
        return parseIntSafe(first, fallback);
    }

    private static ZoneId parseTimezoneArg(String args, int argIndex) {
        if (args.isEmpty()) {
            return null;
        }
        String[] parts = args.split(",");
        if (argIndex >= parts.length) {
            return null;
        }
        String raw = parts[argIndex].trim();
        if (raw.length() >= 2 && raw.startsWith("'") && raw.endsWith("'")) {
            raw = raw.substring(1, raw.length() - 1);
        }
        if (raw.isEmpty()) {
            return null;
        }
        try {
            return ZoneId.of(raw);
        } catch (Exception e) {
            return null;
        }
    }

    private static int parseIntSafe(String text, int fallback) {
        try {
            return Integer.parseInt(text.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
