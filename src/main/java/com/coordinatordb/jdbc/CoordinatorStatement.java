package com.coordinatordb.jdbc;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * JDBC {@link Statement} implementation over CoordinatorDB's HTTP SQL interface.
 */
class CoordinatorStatement implements Statement {

    protected final CoordinatorConnection connection;
    protected final List<String> batchSql = new ArrayList<>();
    protected final AtomicReference<CompletableFuture<?>> activeRequest = new AtomicReference<>();
    protected final AtomicReference<AutoCloseable> activeStream = new AtomicReference<>();

    protected CoordinatorResultSet currentResultSet;
    protected long currentUpdateCount = -1;
    protected long maxRows = 0;
    protected int queryTimeoutSeconds = 0;
    protected int fetchSize = 0;
    protected boolean closeOnCompletion = false;
    protected volatile boolean closed = false;

    CoordinatorStatement(CoordinatorConnection connection) {
        this.connection = connection;
    }

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        checkOpen();
        if (sql == null || sql.isBlank()) {
            throw CoordinatorExceptions.invalidArgument("SQL must not be null or empty");
        }
        boolean hasResult = executeInternal(sql, Collections.emptyMap());
        if (!hasResult || currentResultSet == null) {
            throw new SQLException("Query did not produce a ResultSet: " + sql, "02000");
        }
        return currentResultSet;
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        return (int) executeLargeUpdate(sql);
    }

    @Override
    public long executeLargeUpdate(String sql) throws SQLException {
        checkOpen();
        if (sql == null || sql.isBlank()) {
            throw CoordinatorExceptions.invalidArgument("SQL must not be null or empty");
        }
        executeInternal(sql, Collections.emptyMap());
        closeCurrentResultSet();
        return currentUpdateCount >= 0 ? currentUpdateCount : 0L;
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        checkOpen();
        if (sql == null || sql.isBlank()) {
            throw CoordinatorExceptions.invalidArgument("SQL must not be null or empty");
        }
        return executeInternal(sql, Collections.emptyMap());
    }

    protected boolean executeInternal(String sql, Map<String, String> queryParams) throws SQLException {
        closeCurrentResultSet();
        currentUpdateCount = -1;

        String useDb = SqlUtils.parseUseDatabase(sql);
        if (useDb != null) {
            if (connection.isInSession()) {
                int timeoutMs = queryTimeoutSeconds > 0 ? queryTimeoutSeconds * 1000 : 0;
                try (CoordinatorHttpClient.HttpQueryResponse resp = connection.executeSql(
                        "USE " + SqlUtils.quoteIdentifier(useDb),
                        Collections.emptyMap(),
                        timeoutMs,
                        activeRequest
                )) {
                    if (resp.body != null) {
                        resp.body.readAllBytes();
                    }
                } catch (java.io.IOException e) {
                    throw CoordinatorExceptions.connectionFailed("Failed to read USE response: " + e.getMessage(), e);
                }
            } else {
                verifyDatabaseExists(useDb);
            }
            connection.setCurrentDatabase(useDb);
            currentUpdateCount = 0;
            return false;
        }

        String preparedSql = SqlUtils.prepareForTsvWithTypes(sql);
        boolean allowHeaderlessRawLine = preparedSql.equals(sql) && !SqlUtils.hasTrailingFormatClause(sql);
        int timeoutMs = queryTimeoutSeconds > 0 ? queryTimeoutSeconds * 1000 : 0;

        CoordinatorHttpClient.HttpQueryResponse response = connection.executeSql(
                preparedSql,
                queryParams,
                timeoutMs,
                activeRequest
        );

        activeStream.set(response);
        CoordinatorResultSet rs;
        try {
            rs = CoordinatorResultSet.fromTsvStream(this, response, maxRows, allowHeaderlessRawLine);
        } catch (SQLException e) {
            activeStream.compareAndSet(response, null);
            throw e;
        }
        if (rs != null) {
            activeStream.set(rs);
            connection.registerActiveSessionStream(rs);
            currentResultSet = rs;
            currentUpdateCount = -1;
            return true;
        } else {
            activeStream.compareAndSet(response, null);
            currentResultSet = null;
            currentUpdateCount = 0;
            return false;
        }
    }

    private void verifyDatabaseExists(String dbName) throws SQLException {
        String checkSql = "SELECT object_name FROM system.database_catalog WHERE object_name = "
                + SqlUtils.quoteSqlString(dbName)
                + "\nFORMAT " + SqlUtils.TSV_WITH_TYPES_FORMAT;
        CoordinatorHttpClient.HttpQueryResponse response = connection.getHttpClient().execute(
                "system",
                checkSql,
                Collections.emptyMap(),
                true,
                queryTimeoutSeconds > 0 ? queryTimeoutSeconds * 1000 : 0,
                activeRequest
        );
        try (CoordinatorResultSet rs = CoordinatorResultSet.fromTsvStream(null, response, 1)) {
            if (rs == null || !rs.next()) {
                throw new SQLException("Unknown database: " + dbName, "42P01");
            }
        }
    }

    void onResultSetClosed(CoordinatorResultSet rs) {
        activeStream.compareAndSet(rs, null);
        connection.releaseActiveSessionStream(rs);
        if (currentResultSet == rs) {
            currentResultSet = null;
            if (closeOnCompletion) {
                try {
                    close();
                } catch (SQLException ignored) {
                    // Best-effort closeOnCompletion.
                }
            }
        }
    }

    protected void closeCurrentResultSet() throws SQLException {
        CoordinatorResultSet rs = currentResultSet;
        currentResultSet = null;
        if (rs != null && !rs.isClosed()) {
            rs.close();
        }
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        checkOpen();
        if (sql == null || sql.isBlank()) {
            throw CoordinatorExceptions.invalidArgument("Batch SQL must not be null or empty");
        }
        batchSql.add(sql);
    }

    @Override
    public void clearBatch() throws SQLException {
        checkOpen();
        batchSql.clear();
    }

    @Override
    public int[] executeBatch() throws SQLException {
        checkOpen();
        if (batchSql.isEmpty()) {
            return new int[0];
        }
        List<String> statements = new ArrayList<>(batchSql);
        batchSql.clear();
        int[] counts = new int[statements.size()];
        for (int i = 0; i < statements.size(); i++) {
            try {
                executeInternal(statements.get(i), Collections.emptyMap());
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
    public void cancel() throws SQLException {
        checkOpen();
        CompletableFuture<?> f = activeRequest.get();
        if (f != null) {
            f.cancel(true);
        }
        AutoCloseable stream = activeStream.getAndSet(null);
        if (stream != null) {
            try {
                stream.close();
            } catch (Exception ignored) {
                // Closing the active HTTP stream triggers server-side RequestResources::drop cancellation.
            }
        }
    }

    @Override
    public void close() throws SQLException {
        if (closed) {
            return;
        }
        closed = true;
        batchSql.clear();
        closeCurrentResultSet();
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public ResultSet getResultSet() throws SQLException {
        checkOpen();
        return currentResultSet;
    }

    @Override
    public int getUpdateCount() throws SQLException {
        checkOpen();
        return (int) currentUpdateCount;
    }

    @Override
    public long getLargeUpdateCount() throws SQLException {
        checkOpen();
        return currentUpdateCount;
    }

    @Override
    public boolean getMoreResults() throws SQLException {
        return getMoreResults(CLOSE_CURRENT_RESULT);
    }

    @Override
    public boolean getMoreResults(int current) throws SQLException {
        checkOpen();
        if (current != KEEP_CURRENT_RESULT) {
            closeCurrentResultSet();
        }
        currentUpdateCount = -1;
        return false;
    }

    @Override
    public int getMaxFieldSize() throws SQLException {
        checkOpen();
        return 0;
    }

    @Override
    public void setMaxFieldSize(int max) throws SQLException {
        checkOpen();
        if (max < 0) {
            throw CoordinatorExceptions.invalidArgument("maxFieldSize must be >= 0");
        }
    }

    @Override
    public int getMaxRows() throws SQLException {
        checkOpen();
        return (int) maxRows;
    }

    @Override
    public long getLargeMaxRows() throws SQLException {
        checkOpen();
        return maxRows;
    }

    @Override
    public void setMaxRows(int max) throws SQLException {
        setLargeMaxRows(max);
    }

    @Override
    public void setLargeMaxRows(long max) throws SQLException {
        checkOpen();
        if (max < 0) {
            throw CoordinatorExceptions.invalidArgument("maxRows must be >= 0");
        }
        this.maxRows = max;
    }

    @Override
    public void setEscapeProcessing(boolean enable) throws SQLException {
        checkOpen();
    }

    @Override
    public int getQueryTimeout() throws SQLException {
        checkOpen();
        return queryTimeoutSeconds;
    }

    @Override
    public void setQueryTimeout(int seconds) throws SQLException {
        checkOpen();
        if (seconds < 0) {
            throw CoordinatorExceptions.invalidArgument("queryTimeout must be >= 0");
        }
        this.queryTimeoutSeconds = seconds;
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
    public void setCursorName(String name) throws SQLException {
        throw CoordinatorExceptions.unsupported("setCursorName");
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        checkOpen();
        if (direction != ResultSet.FETCH_FORWARD && direction != ResultSet.FETCH_UNKNOWN) {
            throw CoordinatorExceptions.unsupported("fetch direction " + direction);
        }
    }

    @Override
    public int getFetchDirection() throws SQLException {
        checkOpen();
        return ResultSet.FETCH_FORWARD;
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
    public int getResultSetConcurrency() throws SQLException {
        checkOpen();
        return ResultSet.CONCUR_READ_ONLY;
    }

    @Override
    public int getResultSetType() throws SQLException {
        checkOpen();
        return ResultSet.TYPE_FORWARD_ONLY;
    }

    @Override
    public Connection getConnection() throws SQLException {
        checkOpen();
        return connection;
    }

    @Override
    public ResultSet getGeneratedKeys() throws SQLException {
        checkOpen();
        return CoordinatorResultSet.inMemory(this, new String[0], new String[0], Collections.emptyList());
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        return executeUpdate(sql);
    }

    @Override
    public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        return executeUpdate(sql);
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws SQLException {
        return executeUpdate(sql);
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        return execute(sql);
    }

    @Override
    public boolean execute(String sql, int[] columnIndexes) throws SQLException {
        return execute(sql);
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws SQLException {
        return execute(sql);
    }

    @Override
    public int getResultSetHoldability() throws SQLException {
        checkOpen();
        return ResultSet.HOLD_CURSORS_OVER_COMMIT;
    }

    @Override
    public void setPoolable(boolean poolable) throws SQLException {
        checkOpen();
    }

    @Override
    public boolean isPoolable() throws SQLException {
        checkOpen();
        return false;
    }

    @Override
    public void closeOnCompletion() throws SQLException {
        checkOpen();
        this.closeOnCompletion = true;
    }

    @Override
    public boolean isCloseOnCompletion() throws SQLException {
        checkOpen();
        return closeOnCompletion;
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

    protected void checkOpen() throws SQLException {
        if (closed || connection.isClosed()) {
            throw CoordinatorExceptions.closed("Statement");
        }
    }
}
