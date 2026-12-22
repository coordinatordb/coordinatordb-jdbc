package com.coordinatordb.jdbc;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.StringReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Forward-only JDBC {@link ResultSet} supporting both O(1)-memory streaming from CoordinatorDB's
 * {@code tsv_with_column_names_and_types} HTTP stream and in-memory metadata tables.
 */
final class CoordinatorResultSet implements ResultSet {

    private static final int SESSION_CLOSE_DRAIN_BYTES = 4 * 1024 * 1024;

    private final Statement statement;
    private final CoordinatorResultSetMetaData metaData;
    private final Map<String, Integer> columnIndexByLowerName;
    private final long maxRows;

    // Streaming source (mutually exclusive with inMemoryRows).
    private final TsvParser.ByteLineReader reader;
    private final AutoCloseable underlyingResource;
    private final boolean statefulSession;
    private byte[] prefetchedLine;
    private boolean prefetchedChecked = false;
    private final boolean rawLineMode;

    // In-memory source (for DatabaseMetaData).
    private final List<String[]> inMemoryRows;
    private int inMemoryCursor = -1;

    private byte[][] currentRowBytes;
    private String[] currentRow;
    private long rowNumber = 0;
    private boolean beforeFirst = true;
    private boolean afterLast = false;
    private boolean lastWasNull = false;
    private boolean closed = false;
    private int fetchSize = 0;

    private CoordinatorResultSet(
            Statement statement,
            CoordinatorResultSetMetaData metaData,
            TsvParser.ByteLineReader reader,
            AutoCloseable underlyingResource,
            boolean statefulSession,
            byte[] prefetchedLine,
            boolean rawLineMode,
            List<String[]> inMemoryRows,
            long maxRows
    ) {
        this.statement = statement;
        this.metaData = metaData;
        this.reader = reader;
        this.underlyingResource = underlyingResource;
        this.statefulSession = statefulSession;
        this.prefetchedLine = prefetchedLine;
        this.prefetchedChecked = prefetchedLine != null;
        this.rawLineMode = rawLineMode;
        this.inMemoryRows = inMemoryRows;
        this.maxRows = maxRows;
        this.columnIndexByLowerName = buildColumnLookup(metaData.getColumnNamesArray());
    }

    /**
     * Parses the two header lines of a {@code tsv_with_column_names_and_types} HTTP stream
     * using byte-accurate framing (preserving arbitrary binary and non-UTF-8 bytes) and returns
     * a streaming {@link CoordinatorResultSet}, or {@code null} if the response body is empty.
     */
    static CoordinatorResultSet fromTsvStream(
            Statement statement,
            CoordinatorHttpClient.HttpQueryResponse response,
            long maxRows
    ) throws SQLException {
        return fromTsvStream(statement, response, maxRows, false);
    }

    static CoordinatorResultSet fromTsvStream(
            Statement statement,
            CoordinatorHttpClient.HttpQueryResponse response,
            long maxRows,
            boolean allowHeaderlessTsvRawLine
    ) throws SQLException {
        TsvParser.ByteLineReader reader = new TsvParser.ByteLineReader(response.body);
        try {
            String ctLower = response.contentType == null ? "" : response.contentType.toLowerCase(Locale.ROOT);
            byte[] firstLine = reader.readLine();
            if (firstLine == null) {
                closeQuietly(reader);
                closeQuietly(response);
                return null;
            }
            if (!response.hasHeader) {
                if (firstLine.length == 0) {
                    closeQuietly(reader);
                    closeQuietly(response);
                    return null;
                }
                if (ctLower.contains("text/tab-separated-values") && !allowHeaderlessTsvRawLine) {
                    closeQuietly(reader);
                    closeQuietly(response);
                    throw new SQLException(
                            "Query returned headerless TSV (" + response.contentType
                                    + "); remove explicit FORMAT clause or use FORMAT tsv_with_column_names_and_types",
                            "22000"
                    );
                }
                CoordinatorResultSetMetaData meta = new CoordinatorResultSetMetaData(
                        new String[]{"result"},
                        new CoordinatorColumnType[]{CoordinatorColumnType.parse("String")}
                );
                return new CoordinatorResultSet(
                        statement, meta, reader, response, response.statefulSession, firstLine, true, null, maxRows);
            }
            String[] names = TsvParser.parseHeaderLineBytes(firstLine);
            byte[] typesLine = reader.readLine();
            if (typesLine == null) {
                closeQuietly(reader);
                closeQuietly(response);
                throw new SQLException("Unexpected EOF while reading CoordinatorDB column types header", "08006");
            }
            String[] rawTypes = TsvParser.parseHeaderLineBytes(typesLine);
            CoordinatorColumnType[] types = new CoordinatorColumnType[names.length];
            for (int i = 0; i < names.length; i++) {
                String rawType = i < rawTypes.length ? rawTypes[i] : "String";
                types[i] = CoordinatorColumnType.parse(rawType);
            }
            CoordinatorResultSetMetaData meta = new CoordinatorResultSetMetaData(names, types);
            return new CoordinatorResultSet(
                    statement, meta, reader, response, response.statefulSession, null, false, null, maxRows);
        } catch (IOException e) {
            closeQuietly(reader);
            closeQuietly(response);
            throw CoordinatorExceptions.ioFailed("Failed reading CoordinatorDB HTTP response headers", e);
        }
    }

    /**
     * Creates an in-memory {@link CoordinatorResultSet} (used for {@link CoordinatorDatabaseMetaData}).
     */
    static CoordinatorResultSet inMemory(
            Statement statement,
            String[] columnNames,
            String[] columnTypeNames,
            List<String[]> rows
    ) {
        CoordinatorColumnType[] types = new CoordinatorColumnType[columnNames.length];
        for (int i = 0; i < columnNames.length; i++) {
            String typeName = (columnTypeNames != null && i < columnTypeNames.length) ? columnTypeNames[i] : "String";
            types[i] = CoordinatorColumnType.parse(typeName);
        }
        CoordinatorResultSetMetaData meta = new CoordinatorResultSetMetaData(columnNames, types);
        List<String[]> safeRows = rows == null ? Collections.emptyList() : rows;
        return new CoordinatorResultSet(statement, meta, null, null, false, null, false, safeRows, 0);
    }

    private static Map<String, Integer> buildColumnLookup(String[] names) {
        Map<String, Integer> map = new HashMap<>(names.length * 2);
        for (int i = 0; i < names.length; i++) {
            map.putIfAbsent(names[i].toLowerCase(Locale.ROOT), i + 1);
        }
        return map;
    }

    @Override
    public boolean next() throws SQLException {
        checkOpen();
        if (afterLast) {
            return false;
        }
        if (maxRows > 0 && rowNumber >= maxRows) {
            currentRow = null;
            beforeFirst = false;
            afterLast = true;
            return false;
        }

        if (inMemoryRows != null) {
            inMemoryCursor++;
            if (inMemoryCursor >= inMemoryRows.size()) {
                currentRow = null;
                beforeFirst = false;
                afterLast = true;
                return false;
            }
            currentRow = inMemoryRows.get(inMemoryCursor);
            beforeFirst = false;
            rowNumber++;
            return true;
        }

        try {
            byte[] line;
            if (prefetchedChecked) {
                line = prefetchedLine;
                prefetchedLine = null;
                prefetchedChecked = false;
            } else {
                line = reader.readLine();
            }
            if (line == null) {
                currentRowBytes = null;
                currentRow = null;
                beforeFirst = false;
                afterLast = true;
                return false;
            }
            currentRowBytes = rawLineMode
                    ? new byte[][]{line}
                    : TsvParser.parseDataLineBytes(line, metaData.getColumnTypesArray());
            currentRow = new String[currentRowBytes.length];
            beforeFirst = false;
            rowNumber++;
            return true;
        } catch (IOException e) {
            throw CoordinatorExceptions.ioFailed("Failed reading next row from CoordinatorDB stream", e);
        }
    }

    @Override
    public void close() throws SQLException {
        if (closed) {
            return;
        }
        closed = true;
        currentRowBytes = null;
        currentRow = null;
        if (reader != null && statefulSession) {
            try {
                reader.closeWithDrain(SESSION_CLOSE_DRAIN_BYTES);
            } catch (Exception ignored) {
                // Best-effort drain/close on stateful session stream.
            }
        } else {
            closeQuietly(reader);
        }
        closeQuietly(underlyingResource);
        if (statement instanceof CoordinatorStatement) {
            ((CoordinatorStatement) statement).onResultSetClosed(this);
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public boolean wasNull() throws SQLException {
        checkOpen();
        return lastWasNull;
    }

    @Override
    public int findColumn(String columnLabel) throws SQLException {
        checkOpen();
        if (columnLabel == null) {
            throw CoordinatorExceptions.invalidArgument("Column label must not be null");
        }
        Integer idx = columnIndexByLowerName.get(columnLabel.toLowerCase(Locale.ROOT));
        if (idx == null) {
            throw new SQLException("Column not found: " + columnLabel, "42703");
        }
        return idx;
    }

    private byte[] rawBytes(int columnIndex) throws SQLException {
        checkOpen();
        if (currentRow == null) {
            throw new SQLException("ResultSet cursor is not positioned on a valid row", "24000");
        }
        if (columnIndex < 1 || columnIndex > metaData.getColumnCount()) {
            throw CoordinatorExceptions.invalidArgument(
                    "Column index out of range: " + columnIndex + " (expected 1.." + metaData.getColumnCount() + ")"
            );
        }
        if (currentRowBytes != null) {
            byte[] b = currentRowBytes[columnIndex - 1];
            lastWasNull = (b == null);
            return b == null ? null : java.util.Arrays.copyOf(b, b.length);
        }
        String value = currentRow[columnIndex - 1];
        lastWasNull = (value == null);
        return value == null ? null : value.getBytes(StandardCharsets.UTF_8);
    }

    private String rawValue(int columnIndex) throws SQLException {
        checkOpen();
        if (currentRow == null) {
            throw new SQLException("ResultSet cursor is not positioned on a valid row", "24000");
        }
        if (columnIndex < 1 || columnIndex > metaData.getColumnCount()) {
            throw CoordinatorExceptions.invalidArgument(
                    "Column index out of range: " + columnIndex + " (expected 1.." + metaData.getColumnCount() + ")"
            );
        }
        int idx = columnIndex - 1;
        if (currentRowBytes != null) {
            byte[] b = currentRowBytes[idx];
            if (b == null) {
                lastWasNull = true;
                return null;
            }
            String cached = currentRow[idx];
            if (cached == null) {
                cached = new String(b, StandardCharsets.UTF_8);
                currentRow[idx] = cached;
            }
            lastWasNull = false;
            return cached;
        }
        String value = currentRow[idx];
        lastWasNull = (value == null);
        return value;
    }

    @Override
    public String getString(int columnIndex) throws SQLException {
        return rawValue(columnIndex);
    }

    @Override
    public String getString(String columnLabel) throws SQLException {
        return getString(findColumn(columnLabel));
    }

    @Override
    public String getNString(int columnIndex) throws SQLException {
        return getString(columnIndex);
    }

    @Override
    public String getNString(String columnLabel) throws SQLException {
        return getString(columnLabel);
    }

    @Override
    public boolean getBoolean(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return false;
        }
        String trimmed = val.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(trimmed) || "1".equals(trimmed) || "t".equals(trimmed) || "yes".equals(trimmed)) {
            return true;
        }
        if ("false".equals(trimmed) || "0".equals(trimmed) || "f".equals(trimmed) || "no".equals(trimmed) || trimmed.isEmpty()) {
            return false;
        }
        try {
            return new BigDecimal(trimmed).compareTo(BigDecimal.ZERO) != 0;
        } catch (NumberFormatException e) {
            throw conversionError(columnIndex, val, "boolean", e);
        }
    }

    @Override
    public boolean getBoolean(String columnLabel) throws SQLException {
        return getBoolean(findColumn(columnLabel));
    }

    @Override
    public byte getByte(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return 0;
        }
        try {
            return Byte.parseByte(val.trim());
        } catch (NumberFormatException e) {
            try {
                return new BigDecimal(val.trim()).byteValueExact();
            } catch (RuntimeException ex) {
                throw conversionError(columnIndex, val, "byte", e);
            }
        }
    }

    @Override
    public byte getByte(String columnLabel) throws SQLException {
        return getByte(findColumn(columnLabel));
    }

    @Override
    public short getShort(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return 0;
        }
        try {
            return Short.parseShort(val.trim());
        } catch (NumberFormatException e) {
            try {
                return new BigDecimal(val.trim()).shortValueExact();
            } catch (RuntimeException ex) {
                throw conversionError(columnIndex, val, "short", e);
            }
        }
    }

    @Override
    public short getShort(String columnLabel) throws SQLException {
        return getShort(findColumn(columnLabel));
    }

    @Override
    public int getInt(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return 0;
        }
        String trimmed = val.trim();
        if ("true".equalsIgnoreCase(trimmed)) {
            return 1;
        }
        if ("false".equalsIgnoreCase(trimmed)) {
            return 0;
        }
        try {
            return Integer.parseInt(trimmed);
        } catch (NumberFormatException e) {
            try {
                return new BigDecimal(trimmed).intValueExact();
            } catch (RuntimeException ex) {
                throw conversionError(columnIndex, val, "int", e);
            }
        }
    }

    @Override
    public int getInt(String columnLabel) throws SQLException {
        return getInt(findColumn(columnLabel));
    }

    @Override
    public long getLong(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return 0L;
        }
        String trimmed = val.trim();
        if ("true".equalsIgnoreCase(trimmed)) {
            return 1L;
        }
        if ("false".equalsIgnoreCase(trimmed)) {
            return 0L;
        }
        try {
            return Long.parseLong(trimmed);
        } catch (NumberFormatException e) {
            try {
                return Long.parseUnsignedLong(trimmed);
            } catch (NumberFormatException e2) {
                try {
                    return new BigDecimal(trimmed).longValueExact();
                } catch (RuntimeException ex) {
                    throw conversionError(columnIndex, val, "long", e);
                }
            }
        }
    }

    @Override
    public long getLong(String columnLabel) throws SQLException {
        return getLong(findColumn(columnLabel));
    }

    @Override
    public float getFloat(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return 0.0f;
        }
        return parseFloatValue(columnIndex, val);
    }

    @Override
    public float getFloat(String columnLabel) throws SQLException {
        return getFloat(findColumn(columnLabel));
    }

    @Override
    public double getDouble(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return 0.0d;
        }
        return parseDoubleValue(columnIndex, val);
    }

    @Override
    public double getDouble(String columnLabel) throws SQLException {
        return getDouble(findColumn(columnLabel));
    }

    @Override
    public BigDecimal getBigDecimal(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        try {
            BigDecimal bd = new BigDecimal(val.trim());
            CoordinatorColumnType type = metaData.getColumnTypeInfo(columnIndex);
            if (type.getJdbcType() == Types.DECIMAL && type.getScale() > bd.scale()) {
                bd = bd.setScale(type.getScale(), RoundingMode.UNNECESSARY);
            }
            return bd;
        } catch (NumberFormatException e) {
            throw conversionError(columnIndex, val, "BigDecimal", e);
        }
    }

    @Override
    public BigDecimal getBigDecimal(String columnLabel) throws SQLException {
        return getBigDecimal(findColumn(columnLabel));
    }

    @Override
    @Deprecated
    public BigDecimal getBigDecimal(int columnIndex, int scale) throws SQLException {
        BigDecimal bd = getBigDecimal(columnIndex);
        return bd == null ? null : bd.setScale(scale, RoundingMode.HALF_UP);
    }

    @Override
    @Deprecated
    public BigDecimal getBigDecimal(String columnLabel, int scale) throws SQLException {
        return getBigDecimal(findColumn(columnLabel), scale);
    }

    @Override
    public byte[] getBytes(int columnIndex) throws SQLException {
        return rawBytes(columnIndex);
    }

    @Override
    public byte[] getBytes(String columnLabel) throws SQLException {
        return getBytes(findColumn(columnLabel));
    }

    @Override
    public Date getDate(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        return Date.valueOf(parseLocalDate(columnIndex, val));
    }

    @Override
    public Date getDate(String columnLabel) throws SQLException {
        return getDate(findColumn(columnLabel));
    }

    @Override
    public Date getDate(int columnIndex, Calendar cal) throws SQLException {
        if (cal == null) {
            return getDate(columnIndex);
        }
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        LocalDate ld = parseLocalDate(columnIndex, val);
        Calendar copy = (Calendar) cal.clone();
        copy.clear();
        copy.set(ld.getYear(), ld.getMonthValue() - 1, ld.getDayOfMonth(), 0, 0, 0);
        return new Date(copy.getTimeInMillis());
    }

    @Override
    public Date getDate(String columnLabel, Calendar cal) throws SQLException {
        return getDate(findColumn(columnLabel), cal);
    }

    @Override
    public Time getTime(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        return parseSqlTime(columnIndex, val, null);
    }

    @Override
    public Time getTime(String columnLabel) throws SQLException {
        return getTime(findColumn(columnLabel));
    }

    @Override
    public Time getTime(int columnIndex, Calendar cal) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        return parseSqlTime(columnIndex, val, cal);
    }

    @Override
    public Time getTime(String columnLabel, Calendar cal) throws SQLException {
        return getTime(findColumn(columnLabel), cal);
    }

    @Override
    public Timestamp getTimestamp(int columnIndex) throws SQLException {
        return getTimestamp(columnIndex, null);
    }

    @Override
    public Timestamp getTimestamp(String columnLabel) throws SQLException {
        return getTimestamp(findColumn(columnLabel));
    }

    @Override
    public Timestamp getTimestamp(int columnIndex, Calendar cal) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        CoordinatorColumnType type = metaData.getColumnTypeInfo(columnIndex);
        ZoneId zone = type.getTimezone();
        if (zone == null && cal != null) {
            zone = cal.getTimeZone().toZoneId();
        }
        return parseTimestamp(columnIndex, val, zone);
    }

    @Override
    public Timestamp getTimestamp(String columnLabel, Calendar cal) throws SQLException {
        return getTimestamp(findColumn(columnLabel), cal);
    }

    @Override
    public Object getObject(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        CoordinatorColumnType type = metaData.getColumnTypeInfo(columnIndex);
        String base = type.getBaseTypeName().toUpperCase(Locale.ROOT);
        switch (base) {
            case "NOTHING":
                return null;
            case "BOOL":
                return getBoolean(columnIndex);
            case "INT8":
                return getByte(columnIndex);
            case "INT16":
            case "UINT8":
                return getShort(columnIndex);
            case "INT32":
            case "UINT16":
                return getInt(columnIndex);
            case "INT64":
            case "UINT32":
                return getLong(columnIndex);
            case "UINT64":
            case "INT128":
            case "UINT128":
            case "INT256":
            case "UINT256":
                return parseBigInteger(columnIndex, val);
            case "FLOAT16":
            case "BFLOAT16":
            case "FLOAT32":
                return parseFloatValue(columnIndex, val);
            case "FLOAT64":
                return parseDoubleValue(columnIndex, val);
            case "DECIMAL":
                return getBigDecimal(columnIndex);
            case "DATE":
            case "DATE32":
                return Date.valueOf(parseLocalDate(columnIndex, val));
            case "TIME":
            case "TIME64":
                return parseSqlTime(columnIndex, val, null);
            case "DATETIME":
            case "DATETIME64":
                return parseTimestamp(columnIndex, val, type.getTimezone());
            case "UUID":
                return parseUuid(columnIndex, val);
            default:
                return val;
        }
    }

    @Override
    public Object getObject(String columnLabel) throws SQLException {
        return getObject(findColumn(columnLabel));
    }

    @Override
    public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
        if (type == null) {
            throw CoordinatorExceptions.invalidArgument("Target type must not be null");
        }
        if (type == byte[].class) {
            return type.cast(rawBytes(columnIndex));
        }
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        if (type == String.class) {
            return type.cast(val);
        }
        if (type == Boolean.class) {
            return type.cast(getBoolean(columnIndex));
        }
        if (type == Byte.class) {
            return type.cast(getByte(columnIndex));
        }
        if (type == Short.class) {
            return type.cast(getShort(columnIndex));
        }
        if (type == Integer.class) {
            return type.cast(getInt(columnIndex));
        }
        if (type == Long.class) {
            return type.cast(getLong(columnIndex));
        }
        if (type == BigInteger.class) {
            return type.cast(parseBigInteger(columnIndex, val));
        }
        if (type == Float.class) {
            return type.cast(parseFloatValue(columnIndex, val));
        }
        if (type == Double.class) {
            return type.cast(parseDoubleValue(columnIndex, val));
        }
        if (type == BigDecimal.class) {
            return type.cast(getBigDecimal(columnIndex));
        }
        if (type == Date.class) {
            return type.cast(Date.valueOf(parseLocalDate(columnIndex, val)));
        }
        if (type == LocalDate.class) {
            return type.cast(parseLocalDate(columnIndex, val));
        }
        if (type == Time.class) {
            return type.cast(parseSqlTime(columnIndex, val, null));
        }
        if (type == LocalTime.class) {
            return type.cast(parseLocalTime(columnIndex, val));
        }
        if (type == Timestamp.class) {
            return type.cast(getTimestamp(columnIndex));
        }
        if (type == LocalDateTime.class) {
            return type.cast(parseLocalDateTime(columnIndex, val));
        }
        if (type == Instant.class) {
            CoordinatorColumnType colType = metaData.getColumnTypeInfo(columnIndex);
            ZoneId zone = colType.getTimezone() != null ? colType.getTimezone() : ZoneOffset.UTC;
            return type.cast(parseTimestamp(columnIndex, val, zone).toInstant());
        }
        if (type == OffsetDateTime.class) {
            CoordinatorColumnType colType = metaData.getColumnTypeInfo(columnIndex);
            String trimmed = val.trim();
            if (trimmed.endsWith("Z") || hasNumericOffset(trimmed)) {
                String iso = trimmed.contains(" ") ? trimmed.replace(' ', 'T') : trimmed;
                return type.cast(OffsetDateTime.parse(iso));
            }
            ZoneId zone = colType.getTimezone() != null ? colType.getTimezone() : ZoneOffset.UTC;
            return type.cast(parseLocalDateTime(columnIndex, val).atZone(zone).toOffsetDateTime());
        }
        if (type == UUID.class) {
            return type.cast(parseUuid(columnIndex, val));
        }
        if (type == Object.class) {
            return type.cast(getObject(columnIndex));
        }
        throw new SQLException("Unsupported target class for getObject: " + type.getName(), "07006");
    }

    @Override
    public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
        return getObject(findColumn(columnLabel), type);
    }

    @Override
    public Object getObject(int columnIndex, Map<String, Class<?>> map) throws SQLException {
        return getObject(columnIndex);
    }

    @Override
    public Object getObject(String columnLabel, Map<String, Class<?>> map) throws SQLException {
        return getObject(findColumn(columnLabel), map);
    }

    @Override
    public InputStream getAsciiStream(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        return val == null ? null : new ByteArrayInputStream(val.getBytes(StandardCharsets.US_ASCII));
    }

    @Override
    public InputStream getAsciiStream(String columnLabel) throws SQLException {
        return getAsciiStream(findColumn(columnLabel));
    }

    @Override
    @Deprecated
    public InputStream getUnicodeStream(int columnIndex) throws SQLException {
        return getBinaryStream(columnIndex);
    }

    @Override
    @Deprecated
    public InputStream getUnicodeStream(String columnLabel) throws SQLException {
        return getBinaryStream(findColumn(columnLabel));
    }

    @Override
    public InputStream getBinaryStream(int columnIndex) throws SQLException {
        byte[] bytes = getBytes(columnIndex);
        return bytes == null ? null : new ByteArrayInputStream(bytes);
    }

    @Override
    public InputStream getBinaryStream(String columnLabel) throws SQLException {
        return getBinaryStream(findColumn(columnLabel));
    }

    @Override
    public Reader getCharacterStream(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        return val == null ? null : new StringReader(val);
    }

    @Override
    public Reader getCharacterStream(String columnLabel) throws SQLException {
        return getCharacterStream(findColumn(columnLabel));
    }

    @Override
    public Reader getNCharacterStream(int columnIndex) throws SQLException {
        return getCharacterStream(columnIndex);
    }

    @Override
    public Reader getNCharacterStream(String columnLabel) throws SQLException {
        return getCharacterStream(findColumn(columnLabel));
    }

    @Override
    public URL getURL(int columnIndex) throws SQLException {
        String val = rawValue(columnIndex);
        if (val == null) {
            return null;
        }
        try {
            return URI.create(val).toURL();
        } catch (IllegalArgumentException | MalformedURLException e) {
            throw conversionError(columnIndex, val, "URL", e);
        }
    }

    @Override
    public URL getURL(String columnLabel) throws SQLException {
        return getURL(findColumn(columnLabel));
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        checkOpen();
        return metaData;
    }

    @Override
    public Statement getStatement() throws SQLException {
        checkOpen();
        return statement;
    }

    @Override
    public SQLWarning getWarnings() throws SQLException {
        checkOpen();
        return null;
    }

    @Override
    public void clearWarnings() throws SQLException {
        checkOpen();
    }

    @Override
    public String getCursorName() throws SQLException {
        throw CoordinatorExceptions.unsupported("getCursorName");
    }

    @Override
    public boolean isBeforeFirst() throws SQLException {
        checkOpen();
        if (!beforeFirst) {
            return false;
        }
        if (inMemoryRows != null) {
            return !inMemoryRows.isEmpty();
        }
        if (!prefetchedChecked) {
            try {
                prefetchedLine = reader.readLine();
                prefetchedChecked = true;
            } catch (IOException e) {
                throw CoordinatorExceptions.ioFailed("Failed peeking first row from CoordinatorDB stream", e);
            }
        }
        return prefetchedLine != null;
    }

    @Override
    public boolean isAfterLast() throws SQLException {
        checkOpen();
        return afterLast;
    }

    @Override
    public boolean isFirst() throws SQLException {
        checkOpen();
        return rowNumber == 1 && !afterLast;
    }

    @Override
    public boolean isLast() throws SQLException {
        throw CoordinatorExceptions.unsupported("isLast on TYPE_FORWARD_ONLY ResultSet");
    }

    @Override
    public int getRow() throws SQLException {
        checkOpen();
        return (beforeFirst || afterLast) ? 0 : (int) rowNumber;
    }

    @Override
    public int getType() throws SQLException {
        checkOpen();
        return TYPE_FORWARD_ONLY;
    }

    @Override
    public int getConcurrency() throws SQLException {
        checkOpen();
        return CONCUR_READ_ONLY;
    }

    @Override
    public int getHoldability() throws SQLException {
        checkOpen();
        return HOLD_CURSORS_OVER_COMMIT;
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        checkOpen();
        if (direction != FETCH_FORWARD && direction != FETCH_UNKNOWN) {
            throw CoordinatorExceptions.unsupported("fetch direction " + direction);
        }
    }

    @Override
    public int getFetchDirection() throws SQLException {
        checkOpen();
        return FETCH_FORWARD;
    }

    @Override
    public void setFetchSize(int rows) throws SQLException {
        checkOpen();
        if (rows < 0) {
            throw CoordinatorExceptions.invalidArgument("fetchSize must be >= 0");
        }
        this.fetchSize = rows;
    }

    @Override
    public int getFetchSize() throws SQLException {
        checkOpen();
        return fetchSize;
    }

    @Override
    public boolean rowUpdated() {
        return false;
    }

    @Override
    public boolean rowInserted() {
        return false;
    }

    @Override
    public boolean rowDeleted() {
        return false;
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) {
            return iface.cast(this);
        }
        throw new SQLException("Cannot unwrap to " + iface.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return iface != null && iface.isInstance(this);
    }

    // --- Parsing helpers ---

    private float parseFloatValue(int columnIndex, String val) throws SQLException {
        String trimmed = val.trim();
        String lower = trimmed.toLowerCase(Locale.ROOT);
        if ("nan".equals(lower) || "-nan".equals(lower)) {
            return Float.NaN;
        }
        if ("inf".equals(lower) || "+inf".equals(lower) || "infinity".equals(lower) || "+infinity".equals(lower)) {
            return Float.POSITIVE_INFINITY;
        }
        if ("-inf".equals(lower) || "-infinity".equals(lower)) {
            return Float.NEGATIVE_INFINITY;
        }
        try {
            return Float.parseFloat(trimmed);
        } catch (NumberFormatException e) {
            throw conversionError(columnIndex, val, "float", e);
        }
    }

    private double parseDoubleValue(int columnIndex, String val) throws SQLException {
        String trimmed = val.trim();
        String lower = trimmed.toLowerCase(Locale.ROOT);
        if ("nan".equals(lower) || "-nan".equals(lower)) {
            return Double.NaN;
        }
        if ("inf".equals(lower) || "+inf".equals(lower) || "infinity".equals(lower) || "+infinity".equals(lower)) {
            return Double.POSITIVE_INFINITY;
        }
        if ("-inf".equals(lower) || "-infinity".equals(lower)) {
            return Double.NEGATIVE_INFINITY;
        }
        try {
            return Double.parseDouble(trimmed);
        } catch (NumberFormatException e) {
            throw conversionError(columnIndex, val, "double", e);
        }
    }

    private BigInteger parseBigInteger(int columnIndex, String val) throws SQLException {
        try {
            return new BigInteger(val.trim());
        } catch (NumberFormatException e) {
            throw conversionError(columnIndex, val, "BigInteger", e);
        }
    }

    private UUID parseUuid(int columnIndex, String val) throws SQLException {
        try {
            return UUID.fromString(val.trim());
        } catch (IllegalArgumentException e) {
            throw conversionError(columnIndex, val, "UUID", e);
        }
    }

    private LocalDate parseLocalDate(int columnIndex, String val) throws SQLException {
        String trimmed = val.trim();
        try {
            if (trimmed.length() > 10 && (trimmed.charAt(10) == ' ' || trimmed.charAt(10) == 'T')) {
                return LocalDate.parse(trimmed.substring(0, 10));
            }
            return LocalDate.parse(trimmed);
        } catch (DateTimeParseException e) {
            throw conversionError(columnIndex, val, "Date", e);
        }
    }

    private Time parseSqlTime(int columnIndex, String val, Calendar cal) throws SQLException {
        LocalTime lt = parseLocalTime(columnIndex, val);
        if (cal != null) {
            Calendar copy = (Calendar) cal.clone();
            copy.clear();
            copy.set(1970, Calendar.JANUARY, 1, lt.getHour(), lt.getMinute(), lt.getSecond());
            copy.set(Calendar.MILLISECOND, lt.getNano() / 1_000_000);
            return new Time(copy.getTimeInMillis());
        }
        Time base = Time.valueOf(lt);
        int millis = lt.getNano() / 1_000_000;
        return millis == 0 ? base : new Time(base.getTime() + millis);
    }

    private LocalTime parseLocalTime(int columnIndex, String val) throws SQLException {
        String trimmed = val.trim();
        try {
            int sep = trimmed.indexOf(' ');
            if (sep < 0) {
                sep = trimmed.indexOf('T');
            }
            if (sep >= 0 && sep + 1 < trimmed.length()) {
                trimmed = trimmed.substring(sep + 1);
            }
            // CoordinatorDB Time/Time64 supports signed and >= 24:00:00 durations (-999:59:59..+999:59:59).
            boolean negative = trimmed.startsWith("-");
            String unsigned = (negative || trimmed.startsWith("+")) ? trimmed.substring(1) : trimmed;
            int firstColon = unsigned.indexOf(':');
            if (firstColon > 0) {
                int secondColon = unsigned.indexOf(':', firstColon + 1);
                if (secondColon > firstColon) {
                    int hours = Integer.parseInt(unsigned.substring(0, firstColon));
                    int minutes = Integer.parseInt(unsigned.substring(firstColon + 1, secondColon));
                    String secPart = unsigned.substring(secondColon + 1);
                    int dot = secPart.indexOf('.');
                    int seconds = Integer.parseInt(dot >= 0 ? secPart.substring(0, dot) : secPart);
                    int nanos = 0;
                    if (dot >= 0) {
                        String frac = secPart.substring(dot + 1);
                        if (frac.length() > 9) {
                            frac = frac.substring(0, 9);
                        }
                        while (frac.length() < 9) {
                            frac += "0";
                        }
                        nanos = Integer.parseInt(frac);
                    }
                    long totalNanos = (((hours * 3600L) + (minutes * 60L) + seconds) * 1_000_000_000L) + nanos;
                    if (negative) {
                        totalNanos = -totalNanos;
                    }
                    long dayNanos = 86_400_000_000_000L;
                    long modNanos = Math.floorMod(totalNanos, dayNanos);
                    return LocalTime.ofNanoOfDay(modNanos);
                }
            }
            return LocalTime.parse(trimmed);
        } catch (DateTimeParseException | NumberFormatException e) {
            throw conversionError(columnIndex, val, "Time", e);
        }
    }

    private LocalDateTime parseLocalDateTime(int columnIndex, String val) throws SQLException {
        String trimmed = val.trim();
        try {
            if (trimmed.length() == 10 && trimmed.charAt(4) == '-' && trimmed.charAt(7) == '-') {
                return LocalDate.parse(trimmed).atStartOfDay();
            }
            if (trimmed.contains(" ")) {
                trimmed = trimmed.replace(' ', 'T');
            }
            if (trimmed.endsWith("Z") || hasNumericOffset(trimmed)) {
                return OffsetDateTime.parse(trimmed).toLocalDateTime();
            }
            return LocalDateTime.parse(trimmed);
        } catch (DateTimeParseException e) {
            throw conversionError(columnIndex, val, "Timestamp", e);
        }
    }

    private Timestamp parseTimestamp(int columnIndex, String val, ZoneId zone) throws SQLException {
        String trimmed = val.trim();
        try {
            if (trimmed.endsWith("Z") || hasNumericOffset(trimmed)) {
                String iso = trimmed.contains(" ") ? trimmed.replace(' ', 'T') : trimmed;
                return Timestamp.from(OffsetDateTime.parse(iso).toInstant());
            }
            LocalDateTime ldt = parseLocalDateTime(columnIndex, trimmed);
            if (zone != null) {
                ZonedDateTime zdt = ldt.atZone(zone);
                return Timestamp.from(zdt.toInstant());
            }
            return Timestamp.valueOf(ldt);
        } catch (DateTimeParseException e) {
            throw conversionError(columnIndex, val, "Timestamp", e);
        }
    }

    private static boolean hasNumericOffset(String s) {
        int t = s.indexOf('T');
        if (t < 0) {
            t = s.indexOf(' ');
        }
        if (t < 0) {
            return false;
        }
        int plus = s.indexOf('+', t);
        int minus = s.indexOf('-', t);
        return plus > t || minus > t;
    }

    private SQLException conversionError(int columnIndex, String value, String target, Throwable cause) {
        return new SQLException(
                "Cannot convert column " + columnIndex + " value '" + value + "' to " + target,
                "22018",
                cause
        );
    }

    private void checkOpen() throws SQLException {
        if (closed) {
            throw CoordinatorExceptions.closed("ResultSet");
        }
    }

    private static void closeQuietly(AutoCloseable resource) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception ignored) {
                // Best-effort cleanup.
            }
        }
    }

    // --- Unsupported scrollable / updatable / LOB operations ---

    @Override public void beforeFirst() throws SQLException { throw CoordinatorExceptions.unsupported("beforeFirst"); }
    @Override public void afterLast() throws SQLException { throw CoordinatorExceptions.unsupported("afterLast"); }
    @Override public boolean first() throws SQLException { throw CoordinatorExceptions.unsupported("first"); }
    @Override public boolean last() throws SQLException { throw CoordinatorExceptions.unsupported("last"); }
    @Override public boolean absolute(int row) throws SQLException { throw CoordinatorExceptions.unsupported("absolute"); }
    @Override public boolean relative(int rows) throws SQLException { throw CoordinatorExceptions.unsupported("relative"); }
    @Override public boolean previous() throws SQLException { throw CoordinatorExceptions.unsupported("previous"); }
    @Override public Ref getRef(int columnIndex) throws SQLException { throw CoordinatorExceptions.unsupported("getRef"); }
    @Override public Ref getRef(String columnLabel) throws SQLException { throw CoordinatorExceptions.unsupported("getRef"); }
    @Override public Blob getBlob(int columnIndex) throws SQLException { throw CoordinatorExceptions.unsupported("getBlob"); }
    @Override public Blob getBlob(String columnLabel) throws SQLException { throw CoordinatorExceptions.unsupported("getBlob"); }
    @Override public Clob getClob(int columnIndex) throws SQLException { throw CoordinatorExceptions.unsupported("getClob"); }
    @Override public Clob getClob(String columnLabel) throws SQLException { throw CoordinatorExceptions.unsupported("getClob"); }
    @Override public Array getArray(int columnIndex) throws SQLException { throw CoordinatorExceptions.unsupported("getArray"); }
    @Override public Array getArray(String columnLabel) throws SQLException { throw CoordinatorExceptions.unsupported("getArray"); }
    @Override public RowId getRowId(int columnIndex) throws SQLException { throw CoordinatorExceptions.unsupported("getRowId"); }
    @Override public RowId getRowId(String columnLabel) throws SQLException { throw CoordinatorExceptions.unsupported("getRowId"); }
    @Override public NClob getNClob(int columnIndex) throws SQLException { throw CoordinatorExceptions.unsupported("getNClob"); }
    @Override public NClob getNClob(String columnLabel) throws SQLException { throw CoordinatorExceptions.unsupported("getNClob"); }
    @Override public SQLXML getSQLXML(int columnIndex) throws SQLException { throw CoordinatorExceptions.unsupported("getSQLXML"); }
    @Override public SQLXML getSQLXML(String columnLabel) throws SQLException { throw CoordinatorExceptions.unsupported("getSQLXML"); }

    @Override public void updateNull(int columnIndex) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBoolean(int columnIndex, boolean x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateByte(int columnIndex, byte x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateShort(int columnIndex, short x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateInt(int columnIndex, int x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateLong(int columnIndex, long x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateFloat(int columnIndex, float x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateDouble(int columnIndex, double x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBigDecimal(int columnIndex, BigDecimal x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateString(int columnIndex, String x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBytes(int columnIndex, byte[] x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateDate(int columnIndex, Date x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateTime(int columnIndex, Time x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateTimestamp(int columnIndex, Timestamp x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateAsciiStream(int columnIndex, InputStream x, int length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBinaryStream(int columnIndex, InputStream x, int length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateCharacterStream(int columnIndex, Reader x, int length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateObject(int columnIndex, Object x, int scaleOrLength) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateObject(int columnIndex, Object x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNull(String columnLabel) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBoolean(String columnLabel, boolean x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateByte(String columnLabel, byte x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateShort(String columnLabel, short x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateInt(String columnLabel, int x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateLong(String columnLabel, long x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateFloat(String columnLabel, float x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateDouble(String columnLabel, double x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBigDecimal(String columnLabel, BigDecimal x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateString(String columnLabel, String x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBytes(String columnLabel, byte[] x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateDate(String columnLabel, Date x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateTime(String columnLabel, Time x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateTimestamp(String columnLabel, Timestamp x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateAsciiStream(String columnLabel, InputStream x, int length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBinaryStream(String columnLabel, InputStream x, int length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateCharacterStream(String columnLabel, Reader reader, int length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateObject(String columnLabel, Object x, int scaleOrLength) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateObject(String columnLabel, Object x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void insertRow() throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateRow() throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void deleteRow() throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void refreshRow() throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void cancelRowUpdates() throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void moveToInsertRow() throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void moveToCurrentRow() throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateRef(int columnIndex, Ref x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateRef(String columnLabel, Ref x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBlob(int columnIndex, Blob x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBlob(String columnLabel, Blob x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateClob(int columnIndex, Clob x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateClob(String columnLabel, Clob x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateArray(int columnIndex, Array x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateArray(String columnLabel, Array x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateRowId(int columnIndex, RowId x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateRowId(String columnLabel, RowId x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNString(int columnIndex, String nString) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNString(String columnLabel, String nString) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNClob(int columnIndex, NClob nClob) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNClob(String columnLabel, NClob nClob) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateSQLXML(int columnIndex, SQLXML xmlObject) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateSQLXML(String columnLabel, SQLXML xmlObject) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNCharacterStream(int columnIndex, Reader x, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNCharacterStream(String columnLabel, Reader reader, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateAsciiStream(int columnIndex, InputStream x, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBinaryStream(int columnIndex, InputStream x, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateCharacterStream(int columnIndex, Reader x, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateAsciiStream(String columnLabel, InputStream x, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBinaryStream(String columnLabel, InputStream x, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateCharacterStream(String columnLabel, Reader reader, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBlob(int columnIndex, InputStream inputStream, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBlob(String columnLabel, InputStream inputStream, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateClob(int columnIndex, Reader reader, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateClob(String columnLabel, Reader reader, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNClob(int columnIndex, Reader reader, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNClob(String columnLabel, Reader reader, long length) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNCharacterStream(int columnIndex, Reader x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNCharacterStream(String columnLabel, Reader reader) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateAsciiStream(int columnIndex, InputStream x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBinaryStream(int columnIndex, InputStream x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateCharacterStream(int columnIndex, Reader x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateAsciiStream(String columnLabel, InputStream x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBinaryStream(String columnLabel, InputStream x) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateCharacterStream(String columnLabel, Reader reader) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBlob(int columnIndex, InputStream inputStream) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateBlob(String columnLabel, InputStream inputStream) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateClob(int columnIndex, Reader reader) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateClob(String columnLabel, Reader reader) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNClob(int columnIndex, Reader reader) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
    @Override public void updateNClob(String columnLabel, Reader reader) throws SQLException { throw CoordinatorExceptions.unsupported("updatable ResultSet"); }
}
