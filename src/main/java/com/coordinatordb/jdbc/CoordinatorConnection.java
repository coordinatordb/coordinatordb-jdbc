package com.coordinatordb.jdbc;

import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * JDBC {@link Connection} over CoordinatorDB's HTTP SQL API.
 *
 * <p>Uses stateless HTTP requests while {@code autoCommit == true}, and switches to a
 * server-side stateful HTTP session ({@code session_id}) with real MVCC Snapshot Isolation
 * transactions and savepoints when {@code setAutoCommit(false)} is called.
 */
public final class CoordinatorConnection implements Connection {

    private static final int ERROR_CODE_INVALID_ARGUMENT = 1012;

    private final CoordinatorConfig config;
    private final CoordinatorHttpClient httpClient;
    private final Properties clientInfo = new Properties();
    private final Object sessionLock = new Object();
    private final AtomicInteger savepointSeq = new AtomicInteger(0);

    private volatile String currentDatabase;
    private volatile String txStartDatabase;
    private volatile boolean readOnly;
    private volatile boolean autoCommit = true;
    private volatile String sessionId;
    private volatile boolean txActive = false;
    private volatile AutoCloseable activeSessionStream;
    private volatile boolean closed = false;
    private volatile int networkTimeoutMillis;
    private volatile CoordinatorDatabaseMetaData metaData;

    CoordinatorConnection(CoordinatorConfig config) throws SQLException {
        this.config = config;
        this.httpClient = new CoordinatorHttpClient(config);
        this.currentDatabase = config.getDatabase();
        this.readOnly = config.isReadOnly();
        this.networkTimeoutMillis = config.getSocketTimeoutMillis();
    }

    CoordinatorConfig getConfig() {
        return config;
    }

    CoordinatorHttpClient getHttpClient() {
        return httpClient;
    }

    String getCurrentDatabase() {
        return currentDatabase;
    }

    void setCurrentDatabase(String database) {
        if (database != null && !database.isBlank()) {
            this.currentDatabase = database.trim();
        }
    }

    boolean isInSession() {
        return !autoCommit && sessionId != null;
    }

    void registerActiveSessionStream(AutoCloseable stream) {
        if (!autoCommit) {
            synchronized (sessionLock) {
                this.activeSessionStream = stream;
            }
        }
    }

    void releaseActiveSessionStream(AutoCloseable stream) {
        synchronized (sessionLock) {
            if (this.activeSessionStream == stream) {
                this.activeSessionStream = null;
            }
        }
    }

    private void closeActiveSessionStreamLocked() {
        AutoCloseable active = this.activeSessionStream;
        this.activeSessionStream = null;
        if (active != null) {
            try {
                active.close();
            } catch (Exception ignored) {
                // Best-effort close before session_close=1 or new control statement.
            }
        }
    }

    /**
     * Executes a SQL statement using either stateless HTTP ({@code autoCommit == true})
     * or the active stateful HTTP session ({@code autoCommit == false}), lazily starting
     * a transaction after a previous {@code commit()} / {@code rollback()} when needed.
     */
    CoordinatorHttpClient.HttpQueryResponse executeSql(
            String sql,
            Map<String, String> queryParams,
            int timeoutMillis,
            AtomicReference<CompletableFuture<?>> activeFutureRef
    ) throws SQLException {
        if (autoCommit) {
            return httpClient.execute(
                    currentDatabase,
                    sql,
                    queryParams,
                    null,
                    readOnly,
                    timeoutMillis,
                    activeFutureRef,
                    null
            );
        }

        String activeSessionId;
        synchronized (sessionLock) {
            checkOpen();
            if (this.activeSessionStream != null) {
                throw new SQLException(
                        "Session has an open streaming ResultSet; close it before executing another statement",
                        "25000"
                );
            }
            if (!txActive && !SqlUtils.isTransactionBoundary(sql)) {
                beginTransactionOnSessionLocked(sessionId, true, timeoutMillis);
            }
            activeSessionId = sessionId;
        }

        // Enforce read-only mode via HTTP GET on read-only sessions (BEGIN/COMMIT/ROLLBACK/SAVEPOINT
        // always run through beginTransactionOnSessionLocked / executeSessionControlLocked with POST).
        boolean useGet = readOnly;
        CoordinatorHttpClient.SessionOptions sessionOpts = new CoordinatorHttpClient.SessionOptions(
                activeSessionId,
                config.getSessionTimeoutSeconds(),
                true
        );
        Boolean[] inTxSink = new Boolean[1];
        try {
            return httpClient.execute(
                    null,
                    sql,
                    queryParams,
                    sessionOpts,
                    useGet,
                    timeoutMillis,
                    activeFutureRef,
                    inTxSink
            );
        } finally {
            syncTransactionState(inTxSink[0]);
        }
    }

    private void syncTransactionState(Boolean serverInTx) {
        if (serverInTx != null) {
            synchronized (sessionLock) {
                if (!autoCommit) {
                    this.txActive = serverInTx;
                }
            }
        }
    }

    private void beginTransactionOnSessionLocked(String sid, boolean sessionCheck, int timeoutMillis) throws SQLException {
        String beginSql = readOnly ? "BEGIN READ ONLY" : "BEGIN";
        CoordinatorHttpClient.SessionOptions opts = new CoordinatorHttpClient.SessionOptions(
                sid,
                config.getSessionTimeoutSeconds(),
                sessionCheck
        );
        Boolean[] inTxSink = new Boolean[1];
        CoordinatorHttpClient.HttpQueryResponse resp = null;
        try {
            resp = httpClient.execute(
                    sessionCheck ? null : currentDatabase,
                    beginSql,
                    Collections.emptyMap(),
                    opts,
                    false,
                    timeoutMillis,
                    null,
                    inTxSink
            );
        } catch (SQLException e) {
            if (!sessionCheck && isUnsupportedHttpSessionsError(e)) {
                throw new SQLFeatureNotSupportedException(
                        "CoordinatorDB server does not support HTTP sessions; upgrade CoordinatorDB or keep autoCommit=true",
                        "0A000",
                        e
                );
            }
            throw e;
        } finally {
            drainQuietly(resp);
        }
        this.txStartDatabase = currentDatabase;
        this.txActive = inTxSink[0] != null ? inTxSink[0] : true;
    }

    private void executeSessionControlLocked(String sql) throws SQLException {
        CoordinatorHttpClient.SessionOptions opts = new CoordinatorHttpClient.SessionOptions(
                sessionId,
                config.getSessionTimeoutSeconds(),
                true
        );
        Boolean[] inTxSink = new Boolean[1];
        CoordinatorHttpClient.HttpQueryResponse resp = null;
        try {
            resp = httpClient.execute(
                    null,
                    sql,
                    Collections.emptyMap(),
                    opts,
                    false,
                    networkTimeoutMillis,
                    null,
                    inTxSink
            );
        } finally {
            drainQuietly(resp);
            if (inTxSink[0] != null) {
                this.txActive = inTxSink[0];
            }
        }
    }

    private static boolean isUnsupportedHttpSessionsError(SQLException e) {
        if (e.getErrorCode() != ERROR_CODE_INVALID_ARGUMENT) {
            return false;
        }
        String msg = e.getMessage();
        return msg != null && msg.contains("Unknown HTTP parameter") && msg.contains("session_id");
    }

    private static void drainQuietly(CoordinatorHttpClient.HttpQueryResponse resp) {
        if (resp == null) {
            return;
        }
        try (CoordinatorHttpClient.HttpQueryResponse toClose = resp) {
            if (toClose.body != null) {
                toClose.body.readAllBytes();
            }
        } catch (Exception ignored) {
            // Response body already closed or empty.
        }
    }

    @Override
    public Statement createStatement() throws SQLException {
        checkOpen();
        return new CoordinatorStatement(this);
    }

    @Override
    public Statement createStatement(int resultSetType, int resultSetConcurrency) throws SQLException {
        checkOpen();
        validateResultSetOptions(resultSetType, resultSetConcurrency);
        return new CoordinatorStatement(this);
    }

    @Override
    public Statement createStatement(int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
        return createStatement(resultSetType, resultSetConcurrency);
    }

    @Override
    public PreparedStatement prepareStatement(String sql) throws SQLException {
        checkOpen();
        return new CoordinatorPreparedStatement(this, sql);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency) throws SQLException {
        checkOpen();
        validateResultSetOptions(resultSetType, resultSetConcurrency);
        return new CoordinatorPreparedStatement(this, sql);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
        return prepareStatement(sql, resultSetType, resultSetConcurrency);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
        return prepareStatement(sql);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
        return prepareStatement(sql);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
        return prepareStatement(sql);
    }

    @Override
    public CallableStatement prepareCall(String sql) throws SQLException {
        throw CoordinatorExceptions.unsupported("prepareCall");
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency) throws SQLException {
        throw CoordinatorExceptions.unsupported("prepareCall");
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
        throw CoordinatorExceptions.unsupported("prepareCall");
    }

    @Override
    public String nativeSQL(String sql) throws SQLException {
        checkOpen();
        return sql;
    }

    @Override
    public void setAutoCommit(boolean autoCommit) throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (this.autoCommit == autoCommit) {
                return;
            }
            if (!autoCommit) {
                String newSessionId = UUID.randomUUID().toString();
                try {
                    beginTransactionOnSessionLocked(newSessionId, false, networkTimeoutMillis);
                } catch (SQLException e) {
                    httpClient.forgetSessionPin(newSessionId);
                    throw e;
                }
                this.sessionId = newSessionId;
                this.autoCommit = false;
            } else {
                closeActiveSessionStreamLocked();
                String oldSessionId = this.sessionId;
                SQLException commitFailure = null;
                if (this.txActive && oldSessionId != null) {
                    try {
                        executeSessionControlLocked("COMMIT");
                    } catch (SQLException e) {
                        commitFailure = e;
                    }
                }
                this.autoCommit = true;
                this.txActive = false;
                this.sessionId = null;
                if (oldSessionId != null) {
                    httpClient.closeSession(oldSessionId, config.getConnectTimeoutMillis());
                }
                if (commitFailure != null) {
                    throw commitFailure;
                }
            }
        }
    }

    @Override
    public boolean getAutoCommit() throws SQLException {
        checkOpen();
        return autoCommit;
    }

    @Override
    public void commit() throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (autoCommit) {
                throw new SQLException("Cannot call commit() when auto-commit is enabled", "25000");
            }
            if (!txActive) {
                return;
            }
            executeSessionControlLocked("COMMIT");
            this.txActive = false;
        }
    }

    @Override
    public void rollback() throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (autoCommit) {
                throw new SQLException("Cannot call rollback() when auto-commit is enabled", "25000");
            }
            if (!txActive) {
                return;
            }
            executeSessionControlLocked("ROLLBACK");
            this.txActive = false;
            if (this.txStartDatabase != null) {
                this.currentDatabase = this.txStartDatabase;
            }
        }
    }

    @Override
    public void close() {
        String oldSessionId;
        AutoCloseable activeStream;
        synchronized (sessionLock) {
            if (closed) {
                return;
            }
            closed = true;
            activeStream = this.activeSessionStream;
            this.activeSessionStream = null;
            oldSessionId = this.sessionId;
            this.sessionId = null;
            this.txActive = false;
        }
        if (activeStream != null) {
            try {
                activeStream.close();
            } catch (Exception ignored) {
                // Close active streaming cursor before session_close=1 so server accepts it.
            }
        }
        if (oldSessionId != null) {
            httpClient.closeSession(oldSessionId, config.getConnectTimeoutMillis());
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public DatabaseMetaData getMetaData() throws SQLException {
        checkOpen();
        CoordinatorDatabaseMetaData md = metaData;
        if (md == null) {
            md = new CoordinatorDatabaseMetaData(this);
            metaData = md;
        }
        return md;
    }

    @Override
    public void setReadOnly(boolean readOnly) throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (this.readOnly == readOnly) {
                return;
            }
            if (!autoCommit && txActive && sessionId != null) {
                executeSessionControlLocked(readOnly ? "SET TRANSACTION READ ONLY" : "SET TRANSACTION READ WRITE");
            }
            this.readOnly = readOnly;
        }
    }

    @Override
    public boolean isReadOnly() {
        return readOnly;
    }

    @Override
    public void setCatalog(String catalog) throws SQLException {
        switchDatabase(catalog);
    }

    @Override
    public String getCatalog() throws SQLException {
        checkOpen();
        return null;
    }

    @Override
    public void setSchema(String schema) throws SQLException {
        switchDatabase(schema);
    }

    private void switchDatabase(String database) throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (database == null || database.isBlank()) {
                return;
            }
            String trimmed = database.trim();
            if (trimmed.equals(this.currentDatabase)) {
                return;
            }
            if (!autoCommit && sessionId != null) {
                executeSessionControlLocked("USE " + SqlUtils.quoteIdentifier(trimmed));
            }
            this.currentDatabase = trimmed;
        }
    }

    void useDatabaseInSession(String database) throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (this.activeSessionStream != null) {
                throw new SQLException(
                        "Session has an open streaming ResultSet; close it before executing another statement",
                        "25000"
                );
            }
            executeSessionControlLocked("USE " + SqlUtils.quoteIdentifier(database));
            this.currentDatabase = database.trim();
        }
    }

    @Override
    public String getSchema() throws SQLException {
        checkOpen();
        return currentDatabase;
    }

    @Override
    public void setTransactionIsolation(int level) throws SQLException {
        checkOpen();
        switch (level) {
            case TRANSACTION_REPEATABLE_READ:
                return;
            case TRANSACTION_READ_UNCOMMITTED:
            case TRANSACTION_READ_COMMITTED:
            case TRANSACTION_SERIALIZABLE:
            case TRANSACTION_NONE:
                throw CoordinatorExceptions.unsupported(
                        "isolation level " + level + " (CoordinatorDB supports MVCC Snapshot Isolation / REPEATABLE READ)"
                );
            default:
                throw CoordinatorExceptions.invalidArgument("Invalid transaction isolation level: " + level);
        }
    }

    @Override
    public int getTransactionIsolation() throws SQLException {
        checkOpen();
        return TRANSACTION_REPEATABLE_READ;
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
    public Map<String, Class<?>> getTypeMap() throws SQLException {
        checkOpen();
        return Collections.emptyMap();
    }

    @Override
    public void setTypeMap(Map<String, Class<?>> map) throws SQLException {
        throw CoordinatorExceptions.unsupported("setTypeMap");
    }

    @Override
    public void setHoldability(int holdability) throws SQLException {
        checkOpen();
        if (holdability != ResultSet.HOLD_CURSORS_OVER_COMMIT) {
            throw CoordinatorExceptions.unsupported("holdability " + holdability);
        }
    }

    @Override
    public int getHoldability() throws SQLException {
        checkOpen();
        return ResultSet.HOLD_CURSORS_OVER_COMMIT;
    }

    /**
     * Pings the CoordinatorDB server using the default timeout and returns structured
     * diagnostics including response message, round-trip latency, and responding endpoint URL.
     *
     * @return a {@link PingResult} for the responding server endpoint
     * @throws SQLException if this connection is closed or all configured endpoints fail
     */
    public PingResult ping() throws SQLException {
        return ping(0);
    }

    /**
     * Pings the CoordinatorDB server with an optional per-attempt timeout in seconds and returns
     * structured diagnostics including response message, round-trip latency, and responding endpoint URL.
     *
     * @param timeoutSeconds per-attempt timeout in seconds, or {@code 0} to use the default timeout
     * @return a {@link PingResult} for the responding server endpoint
     * @throws SQLException if this connection is closed, {@code timeoutSeconds < 0}, or all endpoints fail
     */
    public PingResult ping(int timeoutSeconds) throws SQLException {
        checkOpen();
        if (timeoutSeconds < 0) {
            throw CoordinatorExceptions.invalidArgument("timeoutSeconds must be >= 0");
        }
        return httpClient.pingWithResult(timeoutSeconds);
    }

    @Override
    public boolean isValid(int timeout) throws SQLException {
        if (timeout < 0) {
            throw CoordinatorExceptions.invalidArgument("timeout must be >= 0");
        }
        if (closed) {
            return false;
        }
        return httpClient.ping(timeout);
    }

    @Override
    public void setClientInfo(String name, String value) throws SQLClientInfoException {
        if (name != null) {
            if (value == null) {
                clientInfo.remove(name);
            } else {
                clientInfo.setProperty(name, value);
            }
        }
    }

    @Override
    public void setClientInfo(Properties properties) throws SQLClientInfoException {
        clientInfo.clear();
        if (properties != null) {
            for (String name : properties.stringPropertyNames()) {
                clientInfo.setProperty(name, properties.getProperty(name));
            }
        }
    }

    @Override
    public String getClientInfo(String name) throws SQLException {
        checkOpen();
        return name == null ? null : clientInfo.getProperty(name);
    }

    @Override
    public Properties getClientInfo() throws SQLException {
        checkOpen();
        Properties copy = new Properties();
        copy.putAll(clientInfo);
        return copy;
    }

    @Override
    public void abort(Executor executor) {
        close();
    }

    @Override
    public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
        checkOpen();
        if (milliseconds < 0) {
            throw CoordinatorExceptions.invalidArgument("networkTimeout must be >= 0");
        }
        this.networkTimeoutMillis = milliseconds;
    }

    @Override
    public int getNetworkTimeout() throws SQLException {
        checkOpen();
        return networkTimeoutMillis;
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

    private void checkOpen() throws SQLException {
        if (closed) {
            throw CoordinatorExceptions.closed("Connection");
        }
    }

    private static void validateResultSetOptions(int type, int concurrency) throws SQLException {
        if (type != ResultSet.TYPE_FORWARD_ONLY && type != ResultSet.TYPE_SCROLL_INSENSITIVE) {
            throw CoordinatorExceptions.unsupported("ResultSet type " + type);
        }
        if (concurrency != ResultSet.CONCUR_READ_ONLY) {
            throw CoordinatorExceptions.unsupported("ResultSet concurrency " + concurrency);
        }
    }

    // --- Savepoints ---

    @Override
    public Savepoint setSavepoint() throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (autoCommit) {
                throw new SQLException("Cannot create a savepoint when auto-commit is enabled", "25000");
            }
            if (!txActive) {
                beginTransactionOnSessionLocked(sessionId, true, networkTimeoutMillis);
            }
            int id = savepointSeq.incrementAndGet();
            CoordinatorSavepoint sp = new CoordinatorSavepoint(this, id);
            executeSessionControlLocked("SAVEPOINT " + sp.getSqlIdentifier());
            return sp;
        }
    }

    @Override
    public Savepoint setSavepoint(String name) throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (autoCommit) {
                throw new SQLException("Cannot create a savepoint when auto-commit is enabled", "25000");
            }
            if (name == null || name.isBlank()) {
                throw CoordinatorExceptions.invalidArgument("Savepoint name must not be null or empty");
            }
            if (!txActive) {
                beginTransactionOnSessionLocked(sessionId, true, networkTimeoutMillis);
            }
            CoordinatorSavepoint sp = new CoordinatorSavepoint(this, name);
            executeSessionControlLocked("SAVEPOINT " + sp.getSqlIdentifier());
            return sp;
        }
    }

    @Override
    public void rollback(Savepoint savepoint) throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (autoCommit) {
                throw new SQLException("Cannot roll back to a savepoint when auto-commit is enabled", "25000");
            }
            CoordinatorSavepoint sp = validateSavepoint(savepoint);
            if (!txActive) {
                throw new SQLException("No active transaction for savepoint rollback", "25000");
            }
            executeSessionControlLocked("ROLLBACK TO SAVEPOINT " + sp.getSqlIdentifier());
        }
    }

    @Override
    public void releaseSavepoint(Savepoint savepoint) throws SQLException {
        synchronized (sessionLock) {
            checkOpen();
            if (autoCommit) {
                throw new SQLException("Cannot release a savepoint when auto-commit is enabled", "25000");
            }
            CoordinatorSavepoint sp = validateSavepoint(savepoint);
            if (!txActive) {
                throw new SQLException("No active transaction for savepoint release", "25000");
            }
            executeSessionControlLocked("RELEASE SAVEPOINT " + sp.getSqlIdentifier());
        }
    }

    private CoordinatorSavepoint validateSavepoint(Savepoint savepoint) throws SQLException {
        if (!(savepoint instanceof CoordinatorSavepoint) || !((CoordinatorSavepoint) savepoint).belongsTo(this)) {
            throw CoordinatorExceptions.invalidArgument("Savepoint does not belong to this CoordinatorDB connection");
        }
        return (CoordinatorSavepoint) savepoint;
    }

    // --- Unsupported LOB / Struct / Array factory methods ---

    @Override public Clob createClob() throws SQLException { throw CoordinatorExceptions.unsupported("createClob"); }
    @Override public Blob createBlob() throws SQLException { throw CoordinatorExceptions.unsupported("createBlob"); }
    @Override public NClob createNClob() throws SQLException { throw CoordinatorExceptions.unsupported("createNClob"); }
    @Override public SQLXML createSQLXML() throws SQLException { throw CoordinatorExceptions.unsupported("createSQLXML"); }
    @Override public Array createArrayOf(String typeName, Object[] elements) throws SQLException { throw CoordinatorExceptions.unsupported("createArrayOf"); }
    @Override public Struct createStruct(String typeName, Object[] attributes) throws SQLException { throw CoordinatorExceptions.unsupported("createStruct"); }
}
