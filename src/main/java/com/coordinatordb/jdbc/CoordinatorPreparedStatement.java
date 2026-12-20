package com.coordinatordb.jdbc;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.BatchUpdateException;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLXML;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * JDBC {@link PreparedStatement} with safe client-side parameter binding and automatic
 * multi-row {@code INSERT ... VALUES (...), (...)} batch coalescing (preventing
 * {@code TOO_MANY_PARTS} on {@code MergeColumns} tables).
 */
final class CoordinatorPreparedStatement extends CoordinatorStatement implements PreparedStatement {

    private static final int BATCH_COALESCE_CHUNK_SIZE = 5_000;

    private static final Pattern INSERT_VALUES_PREFIX = Pattern.compile(
            "(?is)^(\\s*INSERT\\s+INTO\\s+.+?\\bVALUES\\s*)(\\(.+\\))\\s*;?\\s*$"
    );

    private final String originalSql;
    private final List<String> segments;
    private final int parameterCount;
    private final Object[] parameters;
    private final boolean[] bound;
    private final List<Object[]> parameterBatches = new ArrayList<>();

    // Non-null when the statement can be coalesced into a single multi-row INSERT VALUES batch.
    private final String insertPrefix;
    private final List<String> insertTupleSegments;

    CoordinatorPreparedStatement(CoordinatorConnection connection, String sql) throws SQLException {
        super(connection);
        if (sql == null || sql.isBlank()) {
            throw CoordinatorExceptions.invalidArgument("Prepared SQL must not be null or empty");
        }
        this.originalSql = sql;
        this.segments = SqlUtils.splitPlaceholders(sql);
        this.parameterCount = segments.size() - 1;
        this.parameters = new Object[parameterCount];
        this.bound = new boolean[parameterCount];

        Matcher m = INSERT_VALUES_PREFIX.matcher(sql);
        if (m.matches() && parameterCount > 0 && isSingleBalancedTuple(m.group(2))) {
            String prefix = m.group(1);
            String tuple = m.group(2);
            List<String> prefixParts = SqlUtils.splitPlaceholders(prefix);
            List<String> tupleParts = SqlUtils.splitPlaceholders(tuple);
            if (prefixParts.size() == 1 && tupleParts.size() - 1 == parameterCount) {
                this.insertPrefix = prefix;
                this.insertTupleSegments = tupleParts;
            } else {
                this.insertPrefix = null;
                this.insertTupleSegments = null;
            }
        } else {
            this.insertPrefix = null;
            this.insertTupleSegments = null;
        }
    }

    /** Returns true when tuple is a single balanced "(...)" expression (supporting nested parens like to_uuid(?)). */
    private static boolean isSingleBalancedTuple(String tuple) {
        if (tuple == null || tuple.length() < 2 || tuple.charAt(0) != '(' || tuple.charAt(tuple.length() - 1) != ')') {
            return false;
        }
        int depth = 0;
        char quote = 0;
        for (int i = 0; i < tuple.length(); i++) {
            char c = tuple.charAt(i);
            if (quote != 0) {
                if (c == '\\' && i + 1 < tuple.length()) {
                    i++;
                } else if (c == quote) {
                    if (i + 1 < tuple.length() && tuple.charAt(i + 1) == quote) {
                        i++;
                    } else {
                        quote = 0;
                    }
                }
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0 && i < tuple.length() - 1) {
                    return false;
                }
                if (depth < 0) {
                    return false;
                }
            }
        }
        return depth == 0 && quote == 0;
    }

    // Per JDBC 4.x specification, Statement methods taking a SQL string must throw SQLException on PreparedStatement.
    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        throw new SQLException("executeQuery(String) cannot be called on a PreparedStatement", "0A000");
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        throw new SQLException("executeUpdate(String) cannot be called on a PreparedStatement", "0A000");
    }

    @Override
    public long executeLargeUpdate(String sql) throws SQLException {
        throw new SQLException("executeLargeUpdate(String) cannot be called on a PreparedStatement", "0A000");
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        throw new SQLException("execute(String) cannot be called on a PreparedStatement", "0A000");
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        throw new SQLException("addBatch(String) cannot be called on a PreparedStatement", "0A000");
    }

    String buildBoundSql(Object[] values, boolean[] boundFlags) throws SQLException {
        StringBuilder sb = new StringBuilder(originalSql.length() + parameterCount * 16);
        for (int i = 0; i < parameterCount; i++) {
            if (!boundFlags[i]) {
                throw new SQLException("Parameter #" + (i + 1) + " is not set", "07002");
            }
            sb.append(segments.get(i));
            sb.append(SqlUtils.formatLiteral(values[i]));
        }
        sb.append(segments.get(parameterCount));
        return sb.toString();
    }

    private String buildTupleSql(Object[] values) throws SQLException {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < parameterCount; i++) {
            sb.append(insertTupleSegments.get(i));
            sb.append(SqlUtils.formatLiteral(values[i]));
        }
        sb.append(insertTupleSegments.get(parameterCount));
        return sb.toString();
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        checkOpen();
        String sql = buildBoundSql(parameters, bound);
        boolean hasResult = executeInternal(sql, Collections.emptyMap());
        if (!hasResult || currentResultSet == null) {
            throw new SQLException("Query did not produce a ResultSet", "02000");
        }
        return currentResultSet;
    }

    @Override
    public int executeUpdate() throws SQLException {
        return (int) executeLargeUpdate();
    }

    @Override
    public long executeLargeUpdate() throws SQLException {
        checkOpen();
        String sql = buildBoundSql(parameters, bound);
        executeInternal(sql, Collections.emptyMap());
        closeCurrentResultSet();
        return currentUpdateCount >= 0 ? currentUpdateCount : 0L;
    }

    @Override
    public boolean execute() throws SQLException {
        checkOpen();
        String sql = buildBoundSql(parameters, bound);
        return executeInternal(sql, Collections.emptyMap());
    }

    @Override
    public void addBatch() throws SQLException {
        checkOpen();
        for (int i = 0; i < parameterCount; i++) {
            if (!bound[i]) {
                throw new SQLException("Parameter #" + (i + 1) + " is not set before addBatch()", "07002");
            }
        }
        parameterBatches.add(Arrays.copyOf(parameters, parameterCount));
    }

    @Override
    public void clearBatch() throws SQLException {
        super.clearBatch();
        parameterBatches.clear();
    }

    @Override
    public int[] executeBatch() throws SQLException {
        checkOpen();
        if (parameterBatches.isEmpty()) {
            return new int[0];
        }
        List<Object[]> rows = new ArrayList<>(parameterBatches);
        parameterBatches.clear();

        int[] counts = new int[rows.size()];
        if (insertPrefix != null && insertTupleSegments != null) {
            // Coalesce INSERT INTO ... VALUES (...) rows into bounded multi-row INSERT chunks.
            int processed = 0;
            while (processed < rows.size()) {
                int end = Math.min(processed + BATCH_COALESCE_CHUNK_SIZE, rows.size());
                StringBuilder sql = new StringBuilder(insertPrefix.length() + (end - processed) * 64);
                sql.append(insertPrefix);
                for (int i = processed; i < end; i++) {
                    if (i > processed) {
                        sql.append(", ");
                    }
                    sql.append(buildTupleSql(rows.get(i)));
                }
                try {
                    executeInternal(sql.toString(), Collections.emptyMap());
                    closeCurrentResultSet();
                    Arrays.fill(counts, processed, end, SUCCESS_NO_INFO);
                    processed = end;
                } catch (SQLException e) {
                    int[] partial = new int[processed];
                    System.arraycopy(counts, 0, partial, 0, processed);
                    throw new BatchUpdateException(e.getMessage(), e.getSQLState(), e.getErrorCode(), partial, e);
                }
            }
            return counts;
        }

        boolean[] allBound = new boolean[parameterCount];
        Arrays.fill(allBound, true);
        for (int i = 0; i < rows.size(); i++) {
            try {
                String sql = buildBoundSql(rows.get(i), allBound);
                executeInternal(sql, Collections.emptyMap());
                closeCurrentResultSet();
                counts[i] = SUCCESS_NO_INFO;
            } catch (SQLException e) {
                int[] partial = new int[i];
                System.arraycopy(counts, 0, partial, 0, i);
                throw new BatchUpdateException(e.getMessage(), e.getSQLState(), e.getErrorCode(), partial, e);
            }
        }
        return counts;
    }

    @Override
    public void clearParameters() throws SQLException {
        checkOpen();
        Arrays.fill(parameters, null);
        Arrays.fill(bound, false);
    }

    private void setParam(int parameterIndex, Object value) throws SQLException {
        checkOpen();
        if (parameterIndex < 1 || parameterIndex > parameterCount) {
            throw CoordinatorExceptions.invalidArgument(
                    "Parameter index out of range: " + parameterIndex + " (expected 1.." + parameterCount + ")"
            );
        }
        parameters[parameterIndex - 1] = value;
        bound[parameterIndex - 1] = true;
    }

    @Override
    public void setNull(int parameterIndex, int sqlType) throws SQLException {
        setParam(parameterIndex, null);
    }

    @Override
    public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException {
        setParam(parameterIndex, null);
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setNString(int parameterIndex, String value) throws SQLException {
        setParam(parameterIndex, value);
    }

    @Override
    public void setBytes(int parameterIndex, byte[] x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setDate(int parameterIndex, Date x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setDate(int parameterIndex, Date x, Calendar cal) throws SQLException {
        if (x == null || cal == null) {
            setParam(parameterIndex, x);
            return;
        }
        ZoneId zone = cal.getTimeZone().toZoneId();
        setParam(parameterIndex, Instant.ofEpochMilli(x.getTime()).atZone(zone).toLocalDate());
    }

    @Override
    public void setTime(int parameterIndex, Time x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setTime(int parameterIndex, Time x, Calendar cal) throws SQLException {
        if (x == null || cal == null) {
            setParam(parameterIndex, x);
            return;
        }
        ZoneId zone = cal.getTimeZone().toZoneId();
        setParam(parameterIndex, Instant.ofEpochMilli(x.getTime()).atZone(zone).toLocalTime());
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x, Calendar cal) throws SQLException {
        if (x == null || cal == null) {
            setParam(parameterIndex, x);
            return;
        }
        ZoneId zone = cal.getTimeZone().toZoneId();
        ZonedDateTime zdt = x.toInstant().atZone(zone);
        setParam(parameterIndex, zdt.toLocalDateTime());
    }

    @Override
    public void setURL(int parameterIndex, URL x) throws SQLException {
        setParam(parameterIndex, x == null ? null : x.toString());
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        setParam(parameterIndex, x);
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, int length) throws SQLException {
        setParam(parameterIndex, readStreamAsString(x, length, StandardCharsets.US_ASCII));
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, long length) throws SQLException {
        setParam(parameterIndex, readStreamAsString(x, length, StandardCharsets.US_ASCII));
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x) throws SQLException {
        setParam(parameterIndex, readStreamAsString(x, -1, StandardCharsets.US_ASCII));
    }

    @Override
    @Deprecated
    public void setUnicodeStream(int parameterIndex, InputStream x, int length) throws SQLException {
        setParam(parameterIndex, readStreamAsString(x, length, StandardCharsets.UTF_8));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, int length) throws SQLException {
        setParam(parameterIndex, readStreamAsBytes(x, length));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, long length) throws SQLException {
        setParam(parameterIndex, readStreamAsBytes(x, length));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x) throws SQLException {
        setParam(parameterIndex, readStreamAsBytes(x, -1));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, int length) throws SQLException {
        setParam(parameterIndex, readReaderAsString(reader, length));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, long length) throws SQLException {
        setParam(parameterIndex, readReaderAsString(reader, length));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader) throws SQLException {
        setParam(parameterIndex, readReaderAsString(reader, -1));
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value, long length) throws SQLException {
        setParam(parameterIndex, readReaderAsString(value, length));
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value) throws SQLException {
        setParam(parameterIndex, readReaderAsString(value, -1));
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        checkOpen();
        return currentResultSet != null ? currentResultSet.getMetaData() : null;
    }

    @Override
    public ParameterMetaData getParameterMetaData() throws SQLException {
        checkOpen();
        return new CoordinatorParameterMetaData(parameterCount);
    }

    private static byte[] readStreamAsBytes(InputStream in, long maxLen) throws SQLException {
        if (in == null) {
            return null;
        }
        try {
            if (maxLen < 0) {
                return in.readAllBytes();
            }
            return in.readNBytes((int) Math.min(maxLen, Integer.MAX_VALUE));
        } catch (IOException e) {
            throw new SQLException("Failed to read parameter InputStream", "HY000", e);
        }
    }

    private static String readStreamAsString(InputStream in, long maxLen, java.nio.charset.Charset charset) throws SQLException {
        byte[] bytes = readStreamAsBytes(in, maxLen);
        return bytes == null ? null : new String(bytes, charset);
    }

    private static String readReaderAsString(Reader reader, long maxLen) throws SQLException {
        if (reader == null) {
            return null;
        }
        try {
            StringBuilder sb = new StringBuilder();
            char[] buf = new char[4096];
            long remaining = maxLen < 0 ? Long.MAX_VALUE : maxLen;
            while (remaining > 0) {
                int toRead = (int) Math.min(buf.length, remaining);
                int n = reader.read(buf, 0, toRead);
                if (n < 0) {
                    break;
                }
                sb.append(buf, 0, n);
                remaining -= n;
            }
            return sb.toString();
        } catch (IOException e) {
            throw new SQLException("Failed to read parameter Reader", "HY000", e);
        }
    }

    // --- Unsupported LOB / SQLXML / Ref / Array setters ---

    @Override public void setRef(int parameterIndex, Ref x) throws SQLException { throw CoordinatorExceptions.unsupported("setRef"); }
    @Override public void setBlob(int parameterIndex, Blob x) throws SQLException { throw CoordinatorExceptions.unsupported("setBlob"); }
    @Override public void setBlob(int parameterIndex, InputStream inputStream, long length) throws SQLException { throw CoordinatorExceptions.unsupported("setBlob"); }
    @Override public void setBlob(int parameterIndex, InputStream inputStream) throws SQLException { throw CoordinatorExceptions.unsupported("setBlob"); }
    @Override public void setClob(int parameterIndex, Clob x) throws SQLException { throw CoordinatorExceptions.unsupported("setClob"); }
    @Override public void setClob(int parameterIndex, Reader reader, long length) throws SQLException { throw CoordinatorExceptions.unsupported("setClob"); }
    @Override public void setClob(int parameterIndex, Reader reader) throws SQLException { throw CoordinatorExceptions.unsupported("setClob"); }
    @Override public void setArray(int parameterIndex, Array x) throws SQLException { throw CoordinatorExceptions.unsupported("setArray"); }
    @Override public void setRowId(int parameterIndex, RowId x) throws SQLException { throw CoordinatorExceptions.unsupported("setRowId"); }
    @Override public void setNClob(int parameterIndex, NClob value) throws SQLException { throw CoordinatorExceptions.unsupported("setNClob"); }
    @Override public void setNClob(int parameterIndex, Reader reader, long length) throws SQLException { throw CoordinatorExceptions.unsupported("setNClob"); }
    @Override public void setNClob(int parameterIndex, Reader reader) throws SQLException { throw CoordinatorExceptions.unsupported("setNClob"); }
    @Override public void setSQLXML(int parameterIndex, SQLXML xmlObject) throws SQLException { throw CoordinatorExceptions.unsupported("setSQLXML"); }
}
