package com.coordinatordb.jdbc;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Savepoint;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for strict JDBC 4.2 transaction contract enforcement, isolation level handling,
 * savepoint object semantics, and fail-fast degradation against legacy servers without HTTP sessions.
 */
class CoordinatorTransactionTest {

    @Test
    void rejectsCommitRollbackAndSavepointsInAutoCommitMode() throws Exception {
        try (Connection conn = DriverManager.getConnection("jdbc:coordinatordb://127.0.0.1:1/default")) {
            assertTrue(conn.getAutoCommit());
            assertEquals(Connection.TRANSACTION_REPEATABLE_READ, conn.getTransactionIsolation());

            // Calling setAutoCommit(true) when already true is a no-op.
            assertDoesNotThrow(() -> conn.setAutoCommit(true));

            SQLException commitEx = assertThrows(SQLException.class, conn::commit);
            assertEquals("25000", commitEx.getSQLState());

            SQLException rollbackEx = assertThrows(SQLException.class, conn::rollback);
            assertEquals("25000", rollbackEx.getSQLState());

            SQLException spEx = assertThrows(SQLException.class, conn::setSavepoint);
            assertEquals("25000", spEx.getSQLState());

            SQLException namedSpEx = assertThrows(SQLException.class, () -> conn.setSavepoint("s1"));
            assertEquals("25000", namedSpEx.getSQLState());

            DatabaseMetaData md = conn.getMetaData();
            assertTrue(md.supportsTransactions());
            assertTrue(md.supportsMultipleTransactions());
            assertTrue(md.supportsSavepoints());
            assertTrue(md.supportsDataDefinitionAndDataManipulationTransactions());
            assertEquals(Connection.TRANSACTION_REPEATABLE_READ, md.getDefaultTransactionIsolation());
            assertTrue(md.supportsTransactionIsolationLevel(Connection.TRANSACTION_REPEATABLE_READ));
            assertFalse(md.supportsTransactionIsolationLevel(Connection.TRANSACTION_SERIALIZABLE));
            assertFalse(md.supportsTransactionIsolationLevel(Connection.TRANSACTION_NONE));
        }
    }

    @Test
    void validatesTransactionIsolationLevels() throws Exception {
        try (Connection conn = DriverManager.getConnection("jdbc:coordinatordb://127.0.0.1:1/default")) {
            // MVCC Snapshot Isolation satisfies READ_UNCOMMITTED, READ_COMMITTED, and REPEATABLE_READ.
            conn.setTransactionIsolation(Connection.TRANSACTION_READ_UNCOMMITTED);
            assertEquals(Connection.TRANSACTION_REPEATABLE_READ, conn.getTransactionIsolation());

            conn.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            assertEquals(Connection.TRANSACTION_REPEATABLE_READ, conn.getTransactionIsolation());

            conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            assertEquals(Connection.TRANSACTION_REPEATABLE_READ, conn.getTransactionIsolation());

            // SERIALIZABLE and TRANSACTION_NONE must not be silently accepted.
            assertThrows(SQLFeatureNotSupportedException.class,
                    () -> conn.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE));
            assertThrows(SQLFeatureNotSupportedException.class,
                    () -> conn.setTransactionIsolation(Connection.TRANSACTION_NONE));

            SQLException invalidEx = assertThrows(SQLException.class,
                    () -> conn.setTransactionIsolation(9999));
            assertEquals("22023", invalidEx.getSQLState());
        }
    }

    @Test
    void throwsFeatureNotSupportedWhenLegacyServerRejectsSessionId() throws Exception {
        HttpServer mockServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockServer.createContext("/", exchange -> {
            byte[] body = "CoordinatorDB::Exception [code=1012 name=INVALID_ARGUMENT]: Unknown HTTP parameter session_id\n"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(400, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        mockServer.start();
        try {
            int port = mockServer.getAddress().getPort();
            try (Connection conn = DriverManager.getConnection("jdbc:coordinatordb://127.0.0.1:" + port + "/default")) {
                SQLFeatureNotSupportedException ex = assertThrows(
                        SQLFeatureNotSupportedException.class,
                        () -> conn.setAutoCommit(false)
                );
                assertEquals("0A000", ex.getSQLState());
                // Must remain in autoCommit=true rather than silently simulating transactions.
                assertTrue(conn.getAutoCommit());
            }
        } finally {
            mockServer.stop(0);
        }
    }

    @Test
    void savepointObjectEnforcesNamedAndUnnamedContracts() throws Exception {
        CoordinatorConfig cfg = CoordinatorConfig.parse("jdbc:coordinatordb://127.0.0.1:1/default", new Properties());
        CoordinatorConnection conn = new CoordinatorConnection(cfg);
        try {
            Savepoint unnamed = new CoordinatorSavepoint(conn, 7);
            assertEquals(7, unnamed.getSavepointId());
            assertThrows(SQLException.class, unnamed::getSavepointName);

            Savepoint named = new CoordinatorSavepoint(conn, "before_step");
            assertEquals("before_step", named.getSavepointName());
            assertThrows(SQLException.class, named::getSavepointId);
        } finally {
            conn.close();
        }
    }
}
