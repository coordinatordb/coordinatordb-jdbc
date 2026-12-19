package com.coordinatordb.jdbc;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end integration test suite executed against a real CoordinatorDB server.
 *
 * <p>Resolves the server in order:
 * <ol>
 *   <li>{@code -Dcoordinatordb.http.url=http://127.0.0.1:24702} (external server, e.g. CI container)</li>
 *   <li>{@code -Dcoordinatordb.binary=/path/to/coordinator-db} (spawns ephemeral local server)</li>
 *   <li>Local sibling workspace build {@code ../database/target/release/coordinator-db}</li>
 * </ol>
 */
class CoordinatorLiveIntegrationTest {

    private static Process serverProcess;
    private static Path tempDataDir;
    private static Path binaryPath;
    private static String jdbcBaseUrl;

    @BeforeAll
    static void startOrConnectServer() throws Exception {
        String externalUrl = System.getProperty("coordinatordb.http.url");
        if (externalUrl != null && !externalUrl.isBlank()) {
            URI uri = URI.create(externalUrl.trim());
            int port = uri.getPort() > 0 ? uri.getPort() : 24702;
            jdbcBaseUrl = "jdbc:coordinatordb://" + uri.getHost() + ":" + port;
            waitForPing(uri.getHost(), port);
            return;
        }

        binaryPath = resolveLocalBinary();
        Assumptions.assumeTrue(binaryPath != null, "No coordinator-db binary or coordinatordb.http.url configured");

        int tcpPort = freePort();
        int httpPort = freePort();
        tempDataDir = Files.createTempDirectory("cdb-jdbc-it-");
        Path configFile = tempDataDir.resolve("config.xml");
        Files.writeString(configFile,
                "<coordinator>\n"
                        + "  <http>\n"
                        + "    <enabled>true</enabled>\n"
                        + "    <host>127.0.0.1</host>\n"
                        + "    <port>" + httpPort + "</port>\n"
                        + "  </http>\n"
                        + "</coordinator>\n",
                StandardCharsets.UTF_8);

        serverProcess = new ProcessBuilder(
                binaryPath.toString(),
                "serve",
                "--path", tempDataDir.toString(),
                "--addr", "127.0.0.1:" + tcpPort,
                "--config", configFile.toString()
        ).redirectErrorStream(true).start();

        waitForPing("127.0.0.1", httpPort);
        jdbcBaseUrl = "jdbc:coordinatordb://127.0.0.1:" + httpPort;
    }

    @AfterAll
    static void stopServer() throws Exception {
        if (serverProcess != null) {
            serverProcess.destroy();
            if (!serverProcess.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)) {
                serverProcess.destroyForcibly();
            }
        }
        deleteQuietly(tempDataDir);
    }

    @Test
    void driverManagerAutoDiscoveryAndDataSource() throws Exception {
        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default")) {
            assertTrue(conn.isValid(5));
            assertEquals("default", conn.getSchema());
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1 AS n, current_database() AS db")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt("n"));
                assertEquals("default", rs.getString("db"));
                assertFalse(rs.next());
            }
        }

        CoordinatorDataSource ds = new CoordinatorDataSource(jdbcBaseUrl + "/default");
        try (Connection conn = ds.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 42 AS answer")) {
            assertTrue(rs.next());
            assertEquals(42L, rs.getLong(1));
        }
    }

    @Test
    void fullDataTypeRoundTrip() throws Exception {
        String table = "jdbc_types_" + System.nanoTime();
        UUID sampleUuid = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");

        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE TABLE " + table + " ("
                    + "id UInt64, "
                    + "i8 Int8, "
                    + "i64 Int64, "
                    + "b Bool, "
                    + "f32 Float32, "
                    + "f64 Float64, "
                    + "dec Decimal(18, 4), "
                    + "s Nullable(String), "
                    + "fs FixedString(4), "
                    + "d Date, "
                    + "tm Time, "
                    + "dt DateTime, "
                    + "dt64 DateTime64(3, 'UTC'), "
                    + "u UUID, "
                    + "ip4 IPv4, "
                    + "arr Array(Int32)"
                    + ") ORDER BY id");

            stmt.executeUpdate("INSERT INTO " + table + " VALUES ("
                    + "18446744073709551615, -5, 9000000000000, true, 1.5, 3.14159265, 12345.6789, "
                    + "'hello\\tworld\\n''quote''\\\\N', 'abcd', "
                    + "to_date('2026-01-15'), CAST('12:34:56' AS Time), "
                    + "CAST('2026-01-15 12:34:56' AS DateTime), "
                    + "CAST('2026-01-15 12:34:56.789' AS DateTime64(3, 'UTC')), "
                    + "to_uuid('" + sampleUuid + "'), CAST('192.168.1.10' AS IPv4), [10, 20, 30]"
                    + "), ("
                    + "2, 0, 0, false, CAST('nan' AS Float32), CAST('-inf' AS Float64), -0.5000, "
                    + "NULL, 'zzzz', "
                    + "to_date('2026-01-16'), CAST('00:00:00' AS Time), "
                    + "CAST('2026-01-16 00:00:00' AS DateTime), "
                    + "CAST('2026-01-16 00:00:00.000' AS DateTime64(3, 'UTC')), "
                    + "to_uuid('00000000-0000-0000-0000-000000000000'), CAST('127.0.0.1' AS IPv4), []"
                    + ")");

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table + " ORDER BY id DESC")) {
                ResultSetMetaData meta = rs.getMetaData();
                assertEquals(16, meta.getColumnCount());
                assertEquals(Types.NUMERIC, meta.getColumnType(1));
                assertEquals("UInt64", meta.getColumnTypeName(1));
                assertEquals(ResultSetMetaData.columnNullable, meta.isNullable(8));
                assertEquals(ResultSetMetaData.columnNoNulls, meta.isNullable(1));

                assertTrue(rs.next());
                assertEquals(new BigInteger("18446744073709551615"), rs.getObject("id"));
                assertEquals((byte) -5, rs.getByte("i8"));
                assertEquals(9000000000000L, rs.getLong("i64"));
                assertTrue(rs.getBoolean("b"));
                assertEquals(1.5f, rs.getFloat("f32"), 0.0001f);
                assertEquals(3.14159265d, rs.getDouble("f64"), 0.000001d);
                assertEquals(new BigDecimal("12345.6789"), rs.getBigDecimal("dec"));
                assertEquals("hello\tworld\n'quote'\\N", rs.getString("s"));
                assertFalse(rs.wasNull());
                assertEquals("abcd", rs.getString("fs"));
                assertEquals(Date.valueOf(LocalDate.of(2026, 1, 15)), rs.getDate("d"));
                assertEquals(LocalDate.of(2026, 1, 15), rs.getObject("d", LocalDate.class));
                assertEquals(Time.valueOf(LocalTime.of(12, 34, 56)), rs.getTime("tm"));
                assertEquals(LocalDateTime.of(2026, 1, 15, 12, 34, 56), rs.getObject("dt", LocalDateTime.class));
                assertEquals(Timestamp.from(java.time.Instant.parse("2026-01-15T12:34:56.789Z")), rs.getTimestamp("dt64"));
                assertEquals(sampleUuid, rs.getObject("u", UUID.class));
                assertEquals("192.168.1.10", rs.getString("ip4"));
                assertEquals("[10,20,30]", rs.getString("arr"));

                assertTrue(rs.next());
                assertEquals(2L, rs.getLong("id"));
                assertFalse(rs.getBoolean("b"));
                assertTrue(Float.isNaN(rs.getFloat("f32")));
                assertEquals(Double.NEGATIVE_INFINITY, rs.getDouble("f64"));
                assertEquals(new BigDecimal("-0.5000"), rs.getBigDecimal("dec"));
                assertNull(rs.getString("s"));
                assertTrue(rs.wasNull());

                assertFalse(rs.next());
            }

            // Empty result set preserves column metadata
            try (ResultSet empty = stmt.executeQuery("SELECT id, s FROM " + table + " WHERE 1 = 0")) {
                assertEquals(2, empty.getMetaData().getColumnCount());
                assertEquals("id", empty.getMetaData().getColumnLabel(1));
                assertEquals("Nullable(String)", empty.getMetaData().getColumnTypeName(2));
                assertFalse(empty.next());
            }

            stmt.executeUpdate("DROP TABLE " + table);
        }
    }

    @Test
    void preparedStatementBatchCoalescingAndSqlInjectionSafety() throws Exception {
        String table = "jdbc_ps_" + System.nanoTime();
        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE TABLE " + table + " ("
                    + "id Int64, label Nullable(String), amount Decimal(12, 2), created_date Date"
                    + ") ORDER BY id");

            // Batch insert 50 rows coalesced into a single INSERT ... VALUES (...), (...) request
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO " + table + " (id, label, amount, created_date) VALUES (?, ?, ?, ?)")) {
                assertEquals(4, ps.getParameterMetaData().getParameterCount());
                for (int i = 1; i <= 50; i++) {
                    ps.setLong(1, i);
                    if (i % 10 == 0) {
                        ps.setNull(2, Types.VARCHAR);
                    } else if (i == 1) {
                        ps.setString(2, "O'Reilly'; DROP TABLE " + table + "; --");
                    } else {
                        ps.setString(2, "item\t" + i);
                    }
                    ps.setBigDecimal(3, new BigDecimal(i + ".50"));
                    ps.setDate(4, Date.valueOf(LocalDate.of(2026, 2, 1)));
                    ps.addBatch();
                }
                int[] counts = ps.executeBatch();
                assertEquals(50, counts.length);
                for (int c : counts) {
                    assertEquals(Statement.SUCCESS_NO_INFO, c);
                }
            }

            // Verify count and injection payload stored literally
            try (PreparedStatement query = conn.prepareStatement(
                    "SELECT id, label, amount FROM " + table + " WHERE label = ?")) {
                query.setString(1, "O'Reilly'; DROP TABLE " + table + "; --");
                try (ResultSet rs = query.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(1L, rs.getLong(1));
                    assertEquals("O'Reilly'; DROP TABLE " + table + "; --", rs.getString(2));
                    assertEquals(new BigDecimal("1.50"), rs.getBigDecimal(3));
                    assertFalse(rs.next());
                }
            }

            // Verify maxRows
            stmt.setMaxRows(5);
            try (ResultSet rs = stmt.executeQuery("SELECT id FROM " + table + " ORDER BY id")) {
                int count = 0;
                while (rs.next()) {
                    count++;
                }
                assertEquals(5, count);
            }
            stmt.setMaxRows(0);

            stmt.executeUpdate("DROP TABLE " + table);
        }
    }

    @Test
    void databaseMetaDataSupportsDataGripAndDBeaverIntrospection() throws Exception {
        String dbName = "jdbc_meta_db_" + System.nanoTime();
        String tblName = "orders_meta";
        String viewName = "orders_view";

        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE DATABASE " + dbName);
            stmt.execute("USE " + dbName);
            assertEquals(dbName, conn.getSchema());

            try (ResultSet rs = stmt.executeQuery("SELECT current_database()")) {
                assertTrue(rs.next());
                assertEquals(dbName, rs.getString(1));
            }

            stmt.executeUpdate("CREATE TABLE " + tblName + " ("
                    + "order_id UInt64, "
                    + "customer Nullable(String), "
                    + "total Decimal(14, 2) DEFAULT 0.00, "
                    + "doubled Float64 REALIZED to_float64(total) * 2.0"
                    + ") ORDER BY order_id");
            stmt.executeUpdate("CREATE VIEW " + viewName + " AS SELECT order_id, customer FROM " + tblName);

            DatabaseMetaData md = conn.getMetaData();
            assertEquals("CoordinatorDB", md.getDatabaseProductName());
            assertNotNull(md.getDatabaseProductVersion());
            assertEquals("CoordinatorDB JDBC Driver", md.getDriverName());
            assertTrue(md.getURL().startsWith("jdbc:coordinatordb:"));

            // Schemas
            Set<String> schemas = new HashSet<>();
            try (ResultSet rs = md.getSchemas()) {
                while (rs.next()) {
                    schemas.add(rs.getString("TABLE_SCHEM"));
                }
            }
            assertTrue(schemas.contains("default"));
            assertTrue(schemas.contains("system"));
            assertTrue(schemas.contains(dbName));

            // Tables & Views in custom DB
            Map<String, String> tableTypes = new HashMap<>();
            try (ResultSet rs = md.getTables(null, dbName, "%", null)) {
                while (rs.next()) {
                    tableTypes.put(rs.getString("TABLE_NAME"), rs.getString("TABLE_TYPE"));
                }
            }
            assertEquals("TABLE", tableTypes.get(tblName));
            assertEquals("VIEW", tableTypes.get(viewName));

            // System tables filter
            Set<String> sysTables = new HashSet<>();
            try (ResultSet rs = md.getTables(null, "system", "%", new String[]{"SYSTEM TABLE"})) {
                while (rs.next()) {
                    sysTables.add(rs.getString("TABLE_NAME"));
                }
            }
            assertTrue(sysTables.contains("database_catalog"));
            assertTrue(sysTables.contains("table_catalog"));
            assertTrue(sysTables.contains("column_catalog"));

            // Columns introspection
            List<String> colNames = new ArrayList<>();
            Map<String, Integer> colJdbcTypes = new HashMap<>();
            Map<String, String> colNullable = new HashMap<>();
            Map<String, String> colGenerated = new HashMap<>();
            try (ResultSet rs = md.getColumns(null, dbName, tblName, "%")) {
                while (rs.next()) {
                    String c = rs.getString("COLUMN_NAME");
                    colNames.add(c);
                    colJdbcTypes.put(c, rs.getInt("DATA_TYPE"));
                    colNullable.put(c, rs.getString("IS_NULLABLE"));
                    colGenerated.put(c, rs.getString("IS_GENERATEDCOLUMN"));
                }
            }
            assertEquals(List.of("order_id", "customer", "total", "doubled"), colNames);
            assertEquals(Types.NUMERIC, colJdbcTypes.get("order_id"));
            assertEquals(Types.VARCHAR, colJdbcTypes.get("customer"));
            assertEquals(Types.DECIMAL, colJdbcTypes.get("total"));
            assertEquals("NO", colNullable.get("order_id"));
            assertEquals("YES", colNullable.get("customer"));
            assertEquals("NO", colGenerated.get("order_id"));
            assertEquals("YES", colGenerated.get("doubled"));

            // Primary keys
            List<String> pkCols = new ArrayList<>();
            try (ResultSet rs = md.getPrimaryKeys(null, dbName, tblName)) {
                while (rs.next()) {
                    pkCols.add(rs.getString("COLUMN_NAME"));
                }
            }
            assertEquals(List.of("order_id"), pkCols);

            // Functions, Procedures, TypeInfo, and auxiliary IDE calls must not throw
            try (ResultSet rs = md.getFunctions(null, null, "abs")) {
                assertTrue(rs.next());
                assertEquals("abs", rs.getString("FUNCTION_NAME"));
            }
            try (ResultSet rs = md.getTypeInfo()) {
                assertTrue(rs.next());
            }
            try (ResultSet rs = md.getImportedKeys(null, dbName, tblName)) {
                assertFalse(rs.next());
            }
            try (ResultSet rs = md.getExportedKeys(null, dbName, tblName)) {
                assertFalse(rs.next());
            }
            try (ResultSet rs = md.getIndexInfo(null, dbName, tblName, false, true)) {
                assertFalse(rs.next());
            }

            stmt.execute("USE default");
            stmt.executeUpdate("DROP DATABASE " + dbName);
        }
    }

    @Test
    void supportsBytesTransactionsCustomFormatCteAndDataGripExecuteLoop() throws Exception {
        String table = "jdbc_extra_" + System.nanoTime();
        String otherTable = "jdbcXextra_" + System.nanoTime();
        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            // DataGrip standard execute() loop for DDL
            assertFalse(stmt.execute("CREATE TABLE " + table + " (id Int64, payload String) ORDER BY id"));
            assertNull(stmt.getResultSet());
            assertEquals(0, stmt.getUpdateCount());
            assertFalse(stmt.getMoreResults());
            assertEquals(-1, stmt.getUpdateCount());

            stmt.executeUpdate("CREATE TABLE " + otherTable + " (id Int64) ORDER BY id");

            // setBytes round-trip via hex_decode
            byte[] payload = "binary-payload-123".getBytes(StandardCharsets.UTF_8);
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
                ps.setLong(1, 7L);
                ps.setBytes(2, payload);
                ps.executeUpdate();
            }

            // DataGrip standard execute() loop for WITH CTE SELECT
            assertTrue(stmt.execute("WITH q AS (SELECT id, payload FROM " + table + ") SELECT * FROM q"));
            assertEquals(-1, stmt.getUpdateCount());
            try (ResultSet rs = stmt.getResultSet()) {
                assertNotNull(rs);
                assertTrue(rs.next());
                assertEquals(7L, rs.getLong("id"));
                assertArrayEquals(payload, rs.getBytes("payload"));
                assertFalse(rs.next());
            }
            assertFalse(stmt.getMoreResults());
            assertEquals(-1, stmt.getUpdateCount());

            // Single-request transaction returning rows
            try (ResultSet rs = stmt.executeQuery(
                    "BEGIN; INSERT INTO " + table + " VALUES (8, 'tx'); SELECT count() FROM " + table + "; COMMIT;")) {
                assertTrue(rs.next());
                assertEquals("2", rs.getString(1));
                assertFalse(rs.next());
            }

            // Explicit FORMAT json_lines preserves output rows
            try (ResultSet rs = stmt.executeQuery("SELECT id FROM " + table + " ORDER BY id FORMAT json_lines")) {
                assertTrue(rs.next());
                assertTrue(rs.getString(1).contains("7"));
                assertTrue(rs.next());
                assertTrue(rs.getString(1).contains("8"));
                assertFalse(rs.next());
            }

            // SHOW TABLES, DESCRIBE, EXPLAIN
            try (ResultSet rs = stmt.executeQuery("SHOW TABLES")) {
                boolean found = false;
                while (rs.next()) {
                    if (table.equals(rs.getString(1))) {
                        found = true;
                    }
                }
                assertTrue(found);
            }
            try (ResultSet rs = stmt.executeQuery("DESCRIBE TABLE " + table)) {
                assertTrue(rs.next());
                assertEquals("id", rs.getString("name"));
            }
            try (ResultSet rs = stmt.executeQuery("EXPLAIN SELECT * FROM " + table)) {
                assertTrue(rs.next());
                assertNotNull(rs.getString(1));
            }

            // Escaped underscore in DatabaseMetaData LIKE pattern matches only literal '_'
            String escaped = table.replace("_", "\\_");
            List<String> matched = new ArrayList<>();
            try (ResultSet rs = conn.getMetaData().getTables(null, "default", escaped, null)) {
                while (rs.next()) {
                    matched.add(rs.getString("TABLE_NAME"));
                }
            }
            assertEquals(List.of(table), matched);

            stmt.executeUpdate("DROP TABLE " + table);
            stmt.executeUpdate("DROP TABLE " + otherTable);
        }
    }

    @Test
    void enforcesReadOnlyModeAndMapsEngineErrors() throws Exception {
        try (Connection roConn = DriverManager.getConnection(jdbcBaseUrl + "/default?readOnly=true");
             Statement stmt = roConn.createStatement()) {
            assertTrue(roConn.isReadOnly());
            try (ResultSet rs = stmt.executeQuery("SELECT 1 + 1 AS two")) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt(1));
            }
            SQLException writeErr = assertThrows(SQLException.class,
                    () -> stmt.executeUpdate("CREATE TABLE should_fail_ro (id UInt64) ORDER BY id"));
            assertEquals("42501", writeErr.getSQLState());
        }

        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            SQLException unknownTable = assertThrows(SQLException.class,
                    () -> stmt.executeQuery("SELECT * FROM definitely_missing_table_xyz"));
            assertEquals(1002, unknownTable.getErrorCode());
            assertEquals("42P01", unknownTable.getSQLState());
        }
    }

    @Test
    void supportsHttpBasicAuthenticationWithUsersXml() throws Exception {
        Assumptions.assumeTrue(binaryPath != null, "Auth test requires local coordinator-db binary");

        int tcpPort = freePort();
        int httpPort = freePort();
        Path authDir = Files.createTempDirectory("cdb-jdbc-auth-");
        Process authProc = null;
        try {
            String password = "s3cr3t-password!";
            String sha256 = sha256Hex(password);
            Path usersFile = authDir.resolve("users.xml");
            Files.writeString(usersFile,
                    "<coordinator>\n"
                            + "  <users>\n"
                            + "    <user>\n"
                            + "      <name>analyst</name>\n"
                            + "      <password_sha256>" + sha256 + "</password_sha256>\n"
                            + "      <admin>true</admin>\n"
                            + "    </user>\n"
                            + "  </users>\n"
                            + "</coordinator>\n",
                    StandardCharsets.UTF_8);

            Path configFile = authDir.resolve("config.xml");
            Files.writeString(configFile,
                    "<coordinator>\n"
                            + "  <http>\n"
                            + "    <enabled>true</enabled>\n"
                            + "    <host>127.0.0.1</host>\n"
                            + "    <port>" + httpPort + "</port>\n"
                            + "  </http>\n"
                            + "</coordinator>\n",
                    StandardCharsets.UTF_8);

            authProc = new ProcessBuilder(
                    binaryPath.toString(),
                    "serve",
                    "--path", authDir.toString(),
                    "--addr", "127.0.0.1:" + tcpPort,
                    "--config", configFile.toString()
            ).redirectErrorStream(true).start();

            waitForPing("127.0.0.1", httpPort);

            String url = "jdbc:coordinatordb://127.0.0.1:" + httpPort + "/default";

            // Valid credentials
            Properties goodProps = new Properties();
            goodProps.setProperty("user", "analyst");
            goodProps.setProperty("password", password);
            try (Connection conn = DriverManager.getConnection(url, goodProps);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 'ok' AS status")) {
                assertTrue(conn.isValid(5));
                assertTrue(rs.next());
                assertEquals("ok", rs.getString(1));
            }

            // Invalid credentials -> 401 / SQLState 28000
            Properties badProps = new Properties();
            badProps.setProperty("user", "analyst");
            badProps.setProperty("password", "wrong");
            try (Connection conn = DriverManager.getConnection(url, badProps);
                 Statement stmt = conn.createStatement()) {
                assertFalse(conn.isValid(5));
                SQLException ex = assertThrows(SQLNonTransientConnectionException.class,
                        () -> stmt.executeQuery("SELECT 1"));
                assertEquals("28000", ex.getSQLState());
            }
        } finally {
            if (authProc != null) {
                authProc.destroy();
                if (!authProc.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    authProc.destroyForcibly();
                }
            }
            deleteQuietly(authDir);
        }
    }

    @Test
    void supportsSessionTransactionsCommitRollbackBatchAndSnapshotIsolation() throws Exception {
        String table = "jdbc_tx_" + System.nanoTime();
        String ddlTable = "jdbc_tx_ddl_" + System.nanoTime();
        try (Connection conn1 = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Connection conn2 = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement s1 = conn1.createStatement();
             Statement s2 = conn2.createStatement()) {

            s1.executeUpdate("CREATE TABLE " + table + " (id Int64, label String) ORDER BY id");
            s1.executeUpdate("INSERT INTO " + table + " VALUES (1, 'initial')");

            // Start real server-side transaction on conn1.
            conn1.setAutoCommit(false);
            assertFalse(conn1.getAutoCommit());

            s1.executeUpdate("INSERT INTO " + table + " VALUES (2, 'uncommitted')");
            try (PreparedStatement ps = conn1.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
                ps.setLong(1, 3L);
                ps.setString(2, "batch-1");
                ps.addBatch();
                ps.setLong(1, 4L);
                ps.setString(2, "batch-2");
                ps.addBatch();
                ps.executeBatch();
            }
            s1.executeUpdate("CREATE TABLE " + ddlTable + " (k Int64) ORDER BY k");

            // conn1 sees its own uncommitted rows; conn2 does NOT (MVCC Snapshot Isolation).
            assertEquals(4L, queryLong(s1, "SELECT count() FROM " + table));
            assertEquals(1L, queryLong(s2, "SELECT count() FROM " + table));

            // Rollback genuinely reverts inserts, batches, and DDL.
            conn1.rollback();
            assertFalse(conn1.getAutoCommit());
            assertEquals(1L, queryLong(s2, "SELECT count() FROM " + table));
            assertEquals(0L, queryLong(s2, "EXISTS TABLE " + ddlTable));

            // Second transaction on the same autoCommit=false connection starts lazily and commits.
            s1.executeUpdate("INSERT INTO " + table + " VALUES (10, 'committed')");
            assertEquals(1L, queryLong(s2, "SELECT count() FROM " + table));
            conn1.commit();
            assertEquals(2L, queryLong(s2, "SELECT count() FROM " + table));

            // Switching setAutoCommit(true) commits any active transaction and closes server session.
            s1.executeUpdate("INSERT INTO " + table + " VALUES (11, 'auto-committed-on-toggle')");
            assertEquals(2L, queryLong(s2, "SELECT count() FROM " + table));
            conn1.setAutoCommit(true);
            assertTrue(conn1.getAutoCommit());
            assertEquals(3L, queryLong(s2, "SELECT count() FROM " + table));
        }
    }

    @Test
    void supportsSavepointsAndAbortedTransactionRecovery() throws Exception {
        String table = "jdbc_sp_" + System.nanoTime();
        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {

            stmt.executeUpdate("CREATE TABLE " + table + " (id Int64, note String) ORDER BY id");

            conn.setAutoCommit(false);
            stmt.executeUpdate("INSERT INTO " + table + " VALUES (1, 'first')");

            Savepoint sp1 = conn.setSavepoint();
            assertTrue(sp1.getSavepointId() > 0);
            stmt.executeUpdate("INSERT INTO " + table + " VALUES (2, 'discarded-by-unnamed')");

            Savepoint sp2 = conn.setSavepoint("before_error");
            assertEquals("before_error", sp2.getSavepointName());
            stmt.executeUpdate("INSERT INTO " + table + " VALUES (3, 'discarded-by-named')");

            // Trigger an error inside the transaction -> server enters Aborted state.
            assertThrows(SQLException.class, () -> stmt.executeQuery("SELECT * FROM nonexistent_table_xyz"));

            // Recover to sp2, then roll back further to sp1, release sp1, insert final row, and commit.
            conn.rollback(sp2);
            assertEquals(2L, queryLong(stmt, "SELECT count() FROM " + table));

            conn.rollback(sp1);
            conn.releaseSavepoint(sp1);
            stmt.executeUpdate("INSERT INTO " + table + " VALUES (4, 'kept')");
            conn.commit();
            conn.setAutoCommit(true);

            try (ResultSet rs = stmt.executeQuery("SELECT id, note FROM " + table + " ORDER BY id")) {
                assertTrue(rs.next());
                assertEquals(1L, rs.getLong(1));
                assertEquals("first", rs.getString(2));
                assertTrue(rs.next());
                assertEquals(4L, rs.getLong(1));
                assertEquals("kept", rs.getString(2));
                assertFalse(rs.next());
            }
        }
    }

    @Test
    void supportsReadOnlyTransactionsCloseAutoRollbackAndSessionExpiryDetection() throws Exception {
        String table = "jdbc_ro_close_" + System.nanoTime();
        try (Connection setup = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = setup.createStatement()) {
            stmt.executeUpdate("CREATE TABLE " + table + " (id Int64) ORDER BY id");
        }

        // 1. Closing a connection with an uncommitted transaction rolls back immediately.
        try (Connection writer = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = writer.createStatement()) {
            writer.setAutoCommit(false);
            stmt.executeUpdate("INSERT INTO " + table + " VALUES (100)");
            // Intentionally do not commit before close().
        }
        try (Connection reader = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = reader.createStatement()) {
            assertEquals(0L, queryLong(stmt, "SELECT count() FROM " + table));
        }

        // 2. Read-only transaction blocks writes with SQLState 42501 (READ_ONLY).
        try (Connection roConn = DriverManager.getConnection(jdbcBaseUrl + "/default?readOnly=true");
             Statement stmt = roConn.createStatement()) {
            roConn.setAutoCommit(false);
            assertEquals(0L, queryLong(stmt, "SELECT count() FROM " + table));
            SQLException writeEx = assertThrows(SQLException.class,
                    () -> stmt.executeUpdate("INSERT INTO " + table + " VALUES (101)"));
            assertEquals("42501", writeEx.getSQLState());
            roConn.rollback();
            roConn.setAutoCommit(true);
        }

        // 3. Expired session fails honestly (SQLState 25000) instead of silently auto-committing.
        try (Connection shortConn = DriverManager.getConnection(jdbcBaseUrl + "/default?sessionTimeout=1");
             Statement stmt = shortConn.createStatement()) {
            shortConn.setAutoCommit(false);
            stmt.executeUpdate("INSERT INTO " + table + " VALUES (200)");
            Thread.sleep(1300);
            SQLException expiredEx = assertThrows(SQLException.class,
                    () -> stmt.executeUpdate("INSERT INTO " + table + " VALUES (201)"));
            assertEquals("25000", expiredEx.getSQLState());
        }
        try (Connection reader = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = reader.createStatement()) {
            assertEquals(0L, queryLong(stmt, "SELECT count() FROM " + table));
        }
    }

    private static long queryLong(Statement stmt, String sql) throws SQLException {
        try (ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    private static Path resolveLocalBinary() {
        String configured = System.getProperty("coordinatordb.binary");
        if (configured != null && !configured.isBlank()) {
            Path p = Path.of(configured.trim());
            if (Files.isExecutable(p)) {
                return p;
            }
        }
        Path sibling = Path.of("..", "database", "target", "release", "coordinator-db").toAbsolutePath().normalize();
        if (Files.isExecutable(sibling)) {
            return sibling;
        }
        return null;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void waitForPing(String host, int port) throws Exception {
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
        URI uri = URI.create("http://" + host + ":" + port + "/ping");
        for (int i = 0; i < 100; i++) {
            try {
                HttpResponse<String> resp = client.send(
                        HttpRequest.newBuilder(uri).GET().timeout(Duration.ofSeconds(1)).build(),
                        HttpResponse.BodyHandlers.ofString()
                );
                if (resp.statusCode() == 200) {
                    return;
                }
            } catch (Exception ignored) {
                // Retry until server is ready.
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("CoordinatorDB HTTP server did not become ready at " + uri);
    }

    private static String sha256Hex(String input) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
        StringBuilder sb = new StringBuilder(digest.length * 2);
        for (byte b : digest) {
            sb.append(Character.forDigit((b >>> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }

    private static void deleteQuietly(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // Best-effort cleanup.
                }
            });
        } catch (IOException ignored) {
            // Best-effort cleanup.
        }
    }
}
