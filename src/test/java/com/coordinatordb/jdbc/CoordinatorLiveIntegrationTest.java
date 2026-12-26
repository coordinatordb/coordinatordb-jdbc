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
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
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
 *   <li>{@code -Dcoordinatordb.binary=/path/to/coordinatordb} (spawns ephemeral local server)</li>
 *   <li>Local sibling workspace build {@code ../database/target/release/coordinatordb}</li>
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
        Assumptions.assumeTrue(binaryPath != null, "No coordinatordb binary or coordinatordb.http.url configured");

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
    void supportsHttpBasicAuthenticationWithSqlRbac() throws Exception {
        Assumptions.assumeTrue(binaryPath != null, "Auth test requires local coordinatordb binary");

        int tcpPort = freePort();
        int httpPort = freePort();
        Path authDir = Files.createTempDirectory("cdb-jdbc-auth-");
        Process authProc = null;
        try {
            String password = "s3cr3t-password!";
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

            ProcessBuilder pb = new ProcessBuilder(
                    binaryPath.toString(),
                    "serve",
                    "--path", authDir.toString(),
                    "--addr", "127.0.0.1:" + tcpPort,
                    "--config", configFile.toString()
            ).redirectErrorStream(true);
            pb.environment().put("COORDINATORDB_ADMIN_USER", "analyst");
            pb.environment().put("COORDINATORDB_ADMIN_PASSWORD", password);
            authProc = pb.start();

            waitForPing("127.0.0.1", httpPort);

            String url = "jdbc:coordinatordb://127.0.0.1:" + httpPort + "/default";

            // Valid credentials
            Properties goodProps = new Properties();
            goodProps.setProperty("user", "analyst");
            goodProps.setProperty("password", password);
            try (Connection conn = DriverManager.getConnection(url, goodProps);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 'ok' AS status, current_user() AS who")) {
                assertTrue(conn.isValid(5));
                PingResult pingRes = conn.unwrap(CoordinatorConnection.class).ping(5);
                assertTrue(pingRes.isOk());
                assertEquals("Ok.", pingRes.getMessage());
                assertTrue(pingRes.getLatencyMillis() >= 0L);
                assertEquals("http://127.0.0.1:" + httpPort, pingRes.getEndpoint());
                assertTrue(rs.next());
                assertEquals("ok", rs.getString(1));
                assertEquals("analyst", rs.getString(2));
            }

            // Create a disabled user via SQL RBAC to verify ACCOUNT_DISABLED (5013 / HTTP 403)
            try (Connection conn = DriverManager.getConnection(url, goodProps);
                 Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("CREATE USER locked_user WITH PASSWORD 'locked-pw'");
                stmt.executeUpdate("ALTER USER locked_user DISABLE");
            }

            Properties disabledProps = new Properties();
            disabledProps.setProperty("user", "locked_user");
            disabledProps.setProperty("password", "locked-pw");
            try (Connection conn = DriverManager.getConnection(url, disabledProps);
                 Statement stmt = conn.createStatement()) {
                SQLException ex = assertThrows(SQLException.class, () -> stmt.executeQuery("SELECT 1"));
                assertEquals("42501", ex.getSQLState());
                assertEquals(CoordinatorExceptions.CODE_ACCOUNT_DISABLED, ex.getErrorCode());
                assertEquals(403, CoordinatorException.httpStatus(ex));
                assertEquals(ErrorSubtype.PERMISSION, CoordinatorException.errorSubtype(ex));
                assertFalse(CoordinatorException.isRetryable(ex));
            }

            // Invalid credentials -> 401 / SQLState 28000 / code 5008 (AUTHENTICATION_FAILED)
            Properties badProps = new Properties();
            badProps.setProperty("user", "analyst");
            badProps.setProperty("password", "wrong");
            try (Connection conn = DriverManager.getConnection(url, badProps);
                 Statement stmt = conn.createStatement()) {
                assertFalse(conn.isValid(5));
                SQLException pingEx = assertThrows(SQLException.class,
                        () -> conn.unwrap(CoordinatorConnection.class).ping(5));
                assertEquals("28000", pingEx.getSQLState());
                assertEquals(CoordinatorExceptions.CODE_AUTHENTICATION_FAILED, pingEx.getErrorCode());
                SQLException ex = assertThrows(SQLNonTransientConnectionException.class,
                        () -> stmt.executeQuery("SELECT 1"));
                assertEquals("28000", ex.getSQLState());
                assertEquals(CoordinatorExceptions.CODE_AUTHENTICATION_FAILED, ex.getErrorCode());
            }

            // Missing credentials -> 401 / SQLState 28000 / code 5007 (AUTHENTICATION_REQUIRED)
            try (Connection conn = DriverManager.getConnection(url);
                 Statement stmt = conn.createStatement()) {
                SQLException ex = assertThrows(SQLNonTransientConnectionException.class,
                        () -> stmt.executeQuery("SELECT 1"));
                assertEquals("28000", ex.getSQLState());
                assertEquals(CoordinatorExceptions.CODE_AUTHENTICATION_REQUIRED, ex.getErrorCode());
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

    @Test
    void pingResultAndClusterFailoverAndIsValid() throws Exception {
        String liveHostPort = jdbcBaseUrl.substring("jdbc:coordinatordb://".length());
        String expectedEndpoint = "http://" + liveHostPort;

        // 1. Direct live ping() and ping(5) + isValid(5)
        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default")) {
            assertTrue(conn.isValid(5));

            CoordinatorConnection cdbConn = conn.unwrap(CoordinatorConnection.class);
            PingResult res = cdbConn.ping();
            assertTrue(res.isOk());
            assertEquals("Ok.", res.getMessage());
            assertNotNull(res.getLatency());
            assertFalse(res.getLatency().isNegative());
            assertTrue(res.getLatencyMillis() >= 0L);
            assertEquals(expectedEndpoint, res.getEndpoint());

            PingResult resWithTimeout = cdbConn.ping(5);
            assertTrue(resWithTimeout.isOk());
            assertEquals("Ok.", resWithTimeout.getMessage());
            assertTrue(resWithTimeout.getLatencyMillis() >= 0L);
            assertEquals(expectedEndpoint, resWithTimeout.getEndpoint());
        }

        // 2. Multi-endpoint cluster failover: dead first endpoint -> live second endpoint
        int deadPort = freePort();
        String clusterUrl = "jdbc:coordinatordb://127.0.0.1:" + deadPort + "," + liveHostPort + "/default?connectTimeout=1000";
        try (Connection conn = DriverManager.getConnection(clusterUrl)) {
            PingResult failoverRes = conn.unwrap(CoordinatorConnection.class).ping();
            assertTrue(failoverRes.isOk());
            assertEquals("Ok.", failoverRes.getMessage());
            assertTrue(failoverRes.getLatencyMillis() >= 0L);
            assertEquals(expectedEndpoint, failoverRes.getEndpoint());
            assertTrue(conn.isValid(5));
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 123 AS val")) {
                assertTrue(rs.next());
                assertEquals(123, rs.getInt("val"));
            }
        }

        // Direct query failover on fresh connection without prior ping
        try (Connection conn = DriverManager.getConnection(clusterUrl);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 'survived' AS status")) {
            assertTrue(rs.next());
            assertEquals("survived", rs.getString("status"));
            assertEquals(expectedEndpoint, conn.unwrap(CoordinatorConnection.class).ping(5).getEndpoint());
        }

        // 3. Unreachable server: isValid(5) returns false without throwing; ping() throws SQLException
        String deadUrl = "jdbc:coordinatordb://127.0.0.1:" + deadPort + "/default?connectTimeout=1000";
        try (Connection conn = DriverManager.getConnection(deadUrl)) {
            assertFalse(conn.isValid(5));
            assertThrows(SQLException.class, () -> conn.unwrap(CoordinatorConnection.class).ping(5));
        }
    }

    @Test
    void liveErrorCodesReadOnlyAndAccessDeniedVerification() throws Exception {
        String table = "jdbc_ro_guard_" + System.nanoTime();
        String conflictTable = "jdbc_conflict_" + System.nanoTime();

        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE TABLE " + table + " (id Int64, name String) ORDER BY id");
            stmt.executeUpdate("INSERT INTO " + table + " VALUES (1, 'original')");

            // 1. Live engine error codes & SQLStates
            SQLException syntax = assertThrows(SQLException.class, () -> stmt.executeQuery("SELEC 1"));
            assertEquals(CoordinatorExceptions.CODE_SYNTAX_ERROR, syntax.getErrorCode());
            assertEquals("42601", syntax.getSQLState());

            SQLException unknownTbl = assertThrows(SQLException.class, () -> stmt.executeQuery("SELECT * FROM no_such_tbl_999"));
            assertEquals(CoordinatorExceptions.CODE_UNKNOWN_TABLE, unknownTbl.getErrorCode());
            assertEquals("42P01", unknownTbl.getSQLState());

            SQLException unknownCol = assertThrows(SQLException.class, () -> stmt.executeQuery("SELECT no_such_col FROM " + table));
            assertEquals(CoordinatorExceptions.CODE_UNKNOWN_COLUMN, unknownCol.getErrorCode());
            assertEquals("42703", unknownCol.getSQLState());

            SQLException unknownFunc = assertThrows(SQLException.class, () -> stmt.executeQuery("SELECT no_such_fn_999(1)"));
            assertEquals(CoordinatorExceptions.CODE_UNKNOWN_FUNCTION, unknownFunc.getErrorCode());
            assertEquals("42883", unknownFunc.getSQLState());

            SQLException divZero = assertThrows(SQLException.class, () -> stmt.executeQuery("SELECT int_div(1, 0)"));
            assertEquals(CoordinatorExceptions.CODE_ILLEGAL_DIVISION, divZero.getErrorCode());
            assertEquals("22012", divZero.getSQLState());

            SQLException useUnknownDb = assertThrows(SQLException.class, () -> stmt.execute("USE no_such_db_999"));
            assertEquals(CoordinatorExceptions.CODE_UNKNOWN_DATABASE, useUnknownDb.getErrorCode());
            assertEquals("42P01", useUnknownDb.getSQLState());

            try (Connection badDbConn = DriverManager.getConnection(jdbcBaseUrl + "/no_such_db_999");
                 Statement badDbStmt = badDbConn.createStatement()) {
                SQLException unknownDb = assertThrows(SQLException.class, () -> badDbStmt.executeQuery("SELECT 1"));
                assertEquals(CoordinatorExceptions.CODE_UNKNOWN_DATABASE, unknownDb.getErrorCode());
                assertEquals("42P01", unknownDb.getSQLState());
            }

            // 2. ReadOnly via Properties AND via conn.setReadOnly(true) blocks all DDL/DML without mutating data
            Properties roProps = new Properties();
            roProps.setProperty("readOnly", "true");
            try (Connection roConn = DriverManager.getConnection(jdbcBaseUrl + "/default", roProps);
                 Statement roStmt = roConn.createStatement()) {
                assertTrue(roConn.isReadOnly());
                assertEquals(1L, queryLong(roStmt, "SELECT count() FROM " + table));
                assertReadOnlyBlocked(roStmt, "CREATE TABLE should_not_exist_1 (id Int64) ORDER BY id");
                assertReadOnlyBlocked(roStmt, "INSERT INTO " + table + " VALUES (2, 'bad')");
                assertReadOnlyBlocked(roStmt, "UPDATE " + table + " SET name = 'mutated' WHERE id = 1");
                assertReadOnlyBlocked(roStmt, "DELETE FROM " + table + " WHERE id = 1");
                assertReadOnlyBlocked(roStmt, "DROP TABLE " + table);
            }

            try (Connection dynRoConn = DriverManager.getConnection(jdbcBaseUrl + "/default");
                 Statement dynRoStmt = dynRoConn.createStatement()) {
                dynRoConn.setReadOnly(true);
                assertTrue(dynRoConn.isReadOnly());
                assertEquals(1L, queryLong(dynRoStmt, "SELECT count() FROM " + table));
                assertReadOnlyBlocked(dynRoStmt, "CREATE TABLE should_not_exist_2 (id Int64) ORDER BY id");
                assertReadOnlyBlocked(dynRoStmt, "INSERT INTO " + table + " VALUES (3, 'bad')");
                assertReadOnlyBlocked(dynRoStmt, "UPDATE " + table + " SET name = 'mutated' WHERE id = 1");
                assertReadOnlyBlocked(dynRoStmt, "DELETE FROM " + table + " WHERE id = 1");
                assertReadOnlyBlocked(dynRoStmt, "DROP TABLE " + table);
            }

            // Verify table and row were never mutated
            try (ResultSet rs = stmt.executeQuery("SELECT id, name FROM " + table)) {
                assertTrue(rs.next());
                assertEquals(1L, rs.getLong(1));
                assertEquals("original", rs.getString(2));
                assertFalse(rs.next());
            }

            // 3. TRANSACTION_CONFLICT (1110 / SQLState 40001) on concurrent MVCC updates
            stmt.executeUpdate("CREATE TABLE " + conflictTable + " (k Int64, v Int64) PRIMARY KEY (k) ORDER BY k");
            stmt.executeUpdate("INSERT INTO " + conflictTable + " VALUES (1, 10)");
            try (Connection tx1 = DriverManager.getConnection(jdbcBaseUrl + "/default");
                 Connection tx2 = DriverManager.getConnection(jdbcBaseUrl + "/default");
                 Statement s1 = tx1.createStatement();
                 Statement s2 = tx2.createStatement()) {
                tx1.setAutoCommit(false);
                tx2.setAutoCommit(false);
                s1.executeUpdate("UPDATE " + conflictTable + " SET v = 20 WHERE k = 1");
                s2.executeUpdate("UPDATE " + conflictTable + " SET v = 30 WHERE k = 1");
                tx1.commit();
                SQLException conflict = assertThrows(SQLException.class, tx2::commit);
                assertEquals(CoordinatorExceptions.CODE_TRANSACTION_CONFLICT, conflict.getErrorCode());
                assertEquals("40001", conflict.getSQLState());
            }

            stmt.executeUpdate("DROP TABLE " + table);
            stmt.executeUpdate("DROP TABLE " + conflictTable);
        }

        // 4. ACCESS_DENIED (1106 / SQLState 42501) on live auth server with SQL RBAC role & non-admin user
        if (binaryPath != null) {
            int tcpPort = freePort();
            int httpPort = freePort();
            Path dir = Files.createTempDirectory("cdb-jdbc-acl-");
            Process proc = null;
            try {
                Path cfg = dir.resolve("config.xml");
                Files.writeString(cfg,
                        "<coordinator><http><enabled>true</enabled><host>127.0.0.1</host><port>" + httpPort + "</port></http></coordinator>\n",
                        StandardCharsets.UTF_8);
                ProcessBuilder pb = new ProcessBuilder(
                        binaryPath.toString(), "serve",
                        "--path", dir.toString(),
                        "--addr", "127.0.0.1:" + tcpPort,
                        "--config", cfg.toString()
                ).redirectErrorStream(true);
                pb.environment().put("COORDINATORDB_ADMIN_USER", "admin");
                pb.environment().put("COORDINATORDB_ADMIN_PASSWORD", "pw123");
                proc = pb.start();
                waitForPing("127.0.0.1", httpPort);

                String url = "jdbc:coordinatordb://127.0.0.1:" + httpPort + "/default";
                Properties adminProps = new Properties();
                adminProps.setProperty("user", "admin");
                adminProps.setProperty("password", "pw123");
                try (Connection admin = DriverManager.getConnection(url, adminProps);
                     Statement s = admin.createStatement()) {
                    s.executeUpdate("CREATE TABLE restricted_tbl (id Int64) ORDER BY id");
                    s.executeUpdate("CREATE TABLE allowed_tbl (id Int64) ORDER BY id");
                    s.executeUpdate("INSERT INTO allowed_tbl VALUES (7)");
                    s.executeUpdate("CREATE ROLE reader_role");
                    s.executeUpdate("GRANT SELECT ON default.allowed_tbl TO reader_role");
                    s.executeUpdate("CREATE USER limited WITH PASSWORD 'pw123'");
                    s.executeUpdate("GRANT reader_role TO limited");
                }

                Properties limProps = new Properties();
                limProps.setProperty("user", "limited");
                limProps.setProperty("password", "pw123");
                try (Connection lim = DriverManager.getConnection(url, limProps);
                     Statement s = lim.createStatement()) {
                    try (ResultSet rs = s.executeQuery("SELECT id FROM allowed_tbl")) {
                        assertTrue(rs.next());
                        assertEquals(7L, rs.getLong(1));
                    }
                    SQLException denied = assertThrows(SQLException.class, () -> s.executeQuery("SELECT * FROM restricted_tbl"));
                    assertEquals(CoordinatorExceptions.CODE_ACCESS_DENIED, denied.getErrorCode());
                    assertEquals("42501", denied.getSQLState());
                }
            } finally {
                if (proc != null) {
                    proc.destroy();
                    if (!proc.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)) {
                        proc.destroyForcibly();
                    }
                }
                deleteQuietly(dir);
            }
        }
    }

    private static void assertReadOnlyBlocked(Statement stmt, String sql) {
        SQLException ex = assertThrows(SQLException.class, () -> stmt.executeUpdate(sql), "Expected READ_ONLY for: " + sql);
        assertEquals(CoordinatorExceptions.CODE_READ_ONLY, ex.getErrorCode(), "vendor code for: " + sql);
        assertEquals("42501", ex.getSQLState(), "SQLState for: " + sql);
    }

    @Test
    void comprehensiveTypesAndPreparedStatementBindingsRoundTrip() throws Exception {
        String table = "jdbc_all_types_" + System.nanoTime();
        UUID sampleUuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        BigInteger maxU64 = new BigInteger("18446744073709551615");
        BigInteger minI128 = new BigInteger("-170141183460469231731687303715884105728");
        BigInteger maxU128 = new BigInteger("340282366920938463463374607431768211455");
        BigInteger minI256 = new BigInteger("-57896044618658097711785492504343953926634992332820282019728792003956564819968");
        BigInteger maxU256 = new BigInteger("115792089237316195423570985008687907853269984665640564039457584007913129639935");
        BigDecimal dec12Val = new BigDecimal("19.99");
        BigDecimal dec12Large = new BigDecimal("1234567890.12");
        BigDecimal dec38Val = new BigDecimal("1234567890123456789012345678.1234567891");
        String trickyString = "tab\tnewline\ncr\rbs\\quote'lit\\N_Привет_🚀_日本語";
        LocalDate pre1970 = LocalDate.of(1950, 5, 15);
        LocalDate post2149 = LocalDate.of(2200, 1, 1);
        LocalDate regularDate = LocalDate.of(2026, 6, 15);
        LocalTime timeVal = LocalTime.of(9, 8, 7);
        LocalTime time64Val = LocalTime.of(14, 25, 36, 123_456_000);
        LocalDateTime dtLocal = LocalDateTime.of(2026, 3, 20, 11, 22, 33);
        Instant dt64Instant = Instant.parse("2026-03-20T11:22:33.654321Z");
        OffsetDateTime dt64Offset = OffsetDateTime.parse("2026-03-20T13:22:33.654321+02:00");

        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE TABLE " + table + " ("
                    + "id Int32, "
                    + "b Bool, "
                    + "i8 Int8, "
                    + "i16 Int16, "
                    + "i32 Int32, "
                    + "i64 Int64, "
                    + "u8 UInt8, "
                    + "u16 UInt16, "
                    + "u32 UInt32, "
                    + "u64 UInt64, "
                    + "i128 Int128, "
                    + "u128 UInt128, "
                    + "i256 Int256, "
                    + "u256 UInt256, "
                    + "f32 Float32, "
                    + "f64 Float64, "
                    + "dec12 Decimal(12, 2), "
                    + "dec38 Decimal(38, 10), "
                    + "s String, "
                    + "ns Nullable(String), "
                    + "fs FixedString(8), "
                    + "d Date, "
                    + "d32 Date32, "
                    + "tm Time, "
                    + "tm64 Time64(6), "
                    + "dt DateTime, "
                    + "dt64 DateTime64(6), "
                    + "u UUID, "
                    + "ip4 IPv4, "
                    + "ip6 IPv6, "
                    + "en Enum8('active' = 1, 'paused' = 2), "
                    + "arr Array(String), "
                    + "mp Map(String, Int64), "
                    + "tup Tuple(String, Int64), "
                    + "js JSON"
                    + ") ORDER BY id");

            String insertSql = "INSERT INTO " + table + " VALUES ("
                    + "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    + "CAST(? AS IPv4), CAST(? AS IPv6), ?, ?, ?, (?, ?), CAST(? AS JSON))";

            try (PreparedStatement ps = conn.prepareStatement(insertSql)) {
                // Row 1: full rich values via PreparedStatement setters + pre-1970 LocalDate + Instant
                ps.setInt(1, 1);
                ps.setBoolean(2, true);
                ps.setByte(3, (byte) -128);
                ps.setShort(4, (short) -32768);
                ps.setInt(5, -2147483648);
                ps.setLong(6, -9223372036854775808L);
                ps.setShort(7, (short) 255);
                ps.setInt(8, 65535);
                ps.setLong(9, 4294967295L);
                ps.setObject(10, maxU64);
                ps.setObject(11, minI128);
                ps.setObject(12, maxU128);
                ps.setObject(13, minI256);
                ps.setObject(14, maxU256);
                ps.setFloat(15, Float.POSITIVE_INFINITY);
                ps.setDouble(16, Double.NaN);
                ps.setBigDecimal(17, dec12Val);
                ps.setBigDecimal(18, dec38Val);
                ps.setString(19, trickyString);
                ps.setString(20, "\\N"); // literal \N, NOT NULL!
                ps.setString(21, "fixed123");
                ps.setDate(22, Date.valueOf(regularDate));
                ps.setObject(23, pre1970);
                ps.setTime(24, Time.valueOf(timeVal));
                ps.setObject(25, time64Val);
                ps.setTimestamp(26, Timestamp.valueOf(dtLocal));
                ps.setObject(27, dt64Instant);
                ps.setObject(28, sampleUuid);
                ps.setString(29, "10.20.30.40");
                ps.setString(30, "2001:db8::1");
                ps.setString(31, "active");
                ps.setObject(32, List.of("alpha", "it's", "x\ty"));
                ps.setObject(33, Map.of("k1", 10L, "k2", 20L));
                ps.setString(34, "tuple_lbl");
                ps.setLong(35, 777L);
                ps.setString(36, "{\"hello\":\"world\",\"count\":3}");
                ps.executeUpdate();

                // Row 2: NULL Nullable(String), empty String, post-2149 Date32, -Inf Float64, OffsetDateTime, 12-digit exact Decimal
                ps.setInt(1, 2);
                ps.setBoolean(2, false);
                ps.setByte(3, (byte) 127);
                ps.setShort(4, (short) 32767);
                ps.setInt(5, 2147483647);
                ps.setLong(6, 9223372036854775807L);
                ps.setShort(7, (short) 0);
                ps.setInt(8, 0);
                ps.setLong(9, 0L);
                ps.setObject(10, BigInteger.ZERO);
                ps.setObject(11, BigInteger.ZERO);
                ps.setObject(12, BigInteger.ZERO);
                ps.setObject(13, BigInteger.ZERO);
                ps.setObject(14, BigInteger.ZERO);
                ps.setFloat(15, Float.NEGATIVE_INFINITY);
                ps.setDouble(16, Double.POSITIVE_INFINITY);
                ps.setBigDecimal(17, dec12Large);
                ps.setBigDecimal(18, new BigDecimal("0.0000000000"));
                ps.setString(19, "");
                ps.setNull(20, Types.VARCHAR);
                ps.setString(21, "hi");
                ps.setObject(22, regularDate);
                ps.setObject(23, post2149);
                ps.setObject(24, LocalTime.MIDNIGHT);
                ps.setObject(25, LocalTime.of(23, 59, 59, 999_999_000));
                ps.setObject(26, dtLocal);
                ps.setObject(27, dt64Offset);
                ps.setObject(28, sampleUuid);
                ps.setString(29, "127.0.0.1");
                ps.setString(30, "::1");
                ps.setString(31, "paused");
                ps.setObject(32, List.of());
                ps.setObject(33, Map.of());
                ps.setString(34, "");
                ps.setLong(35, 0L);
                ps.setString(36, "{}");
                ps.executeUpdate();

                // Row 3: empty string in Nullable(String) (wasNull == false!) + -Inf Float64 + pre-1970 java.sql.Date + Timestamp with micros
                Timestamp dt64Ts = Timestamp.valueOf(LocalDateTime.of(2026, 3, 20, 11, 22, 33, 654_321_000));
                ps.setInt(1, 3);
                ps.setBoolean(2, false);
                ps.setByte(3, (byte) 0);
                ps.setShort(4, (short) 0);
                ps.setInt(5, 0);
                ps.setLong(6, 0L);
                ps.setShort(7, (short) 1);
                ps.setInt(8, 1);
                ps.setLong(9, 1L);
                ps.setObject(10, BigInteger.ONE);
                ps.setObject(11, BigInteger.ONE);
                ps.setObject(12, BigInteger.ONE);
                ps.setObject(13, BigInteger.ONE);
                ps.setObject(14, BigInteger.ONE);
                ps.setFloat(15, 0.25f);
                ps.setDouble(16, Double.NEGATIVE_INFINITY);
                ps.setBigDecimal(17, new BigDecimal("0.10"));
                ps.setBigDecimal(18, new BigDecimal("-0.0000000001"));
                ps.setString(19, "\\N");
                ps.setString(20, "");
                ps.setString(21, "12345678");
                ps.setDate(22, Date.valueOf(LocalDate.of(1970, 1, 1)));
                ps.setDate(23, Date.valueOf(pre1970));
                ps.setObject(24, timeVal);
                ps.setObject(25, time64Val);
                ps.setObject(26, dtLocal);
                ps.setTimestamp(27, dt64Ts);
                ps.setObject(28, sampleUuid);
                ps.setString(29, "0.0.0.0");
                ps.setString(30, "::");
                ps.setString(31, "active");
                ps.setObject(32, List.of("only"));
                ps.setObject(33, Map.of("a", -5L));
                ps.setString(34, "z");
                ps.setLong(35, -1L);
                ps.setString(36, "{\"ok\":true}");
                ps.executeUpdate();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table + " ORDER BY id")) {
                // Row 1
                assertTrue(rs.next());
                assertTrue(rs.getBoolean("b"));
                assertEquals((byte) -128, rs.getByte("i8"));
                assertEquals((short) -32768, rs.getShort("i16"));
                assertEquals(-2147483648, rs.getInt("i32"));
                assertEquals(-9223372036854775808L, rs.getLong("i64"));
                assertEquals((short) 255, rs.getShort("u8"));
                assertEquals(65535, rs.getInt("u16"));
                assertEquals(4294967295L, rs.getLong("u32"));
                assertEquals(maxU64, rs.getObject("u64", BigInteger.class));
                assertEquals(minI128, rs.getObject("i128", BigInteger.class));
                assertEquals(maxU128, rs.getObject("u128", BigInteger.class));
                assertEquals(minI256, rs.getObject("i256", BigInteger.class));
                assertEquals(maxU256, rs.getObject("u256", BigInteger.class));
                assertEquals(Float.POSITIVE_INFINITY, rs.getFloat("f32"));
                assertTrue(Double.isNaN(rs.getDouble("f64")));
                assertEquals(new BigDecimal("19.99"), rs.getBigDecimal("dec12"));
                assertEquals(2, rs.getBigDecimal("dec12").scale());
                assertEquals(dec38Val, rs.getBigDecimal("dec38"));
                assertEquals(10, rs.getBigDecimal("dec38").scale());
                assertEquals(trickyString, rs.getString("s"));
                assertEquals("\\N", rs.getString("ns"));
                assertFalse(rs.wasNull());
                assertEquals("fixed123", rs.getString("fs"));
                assertEquals(regularDate, rs.getObject("d", LocalDate.class));
                assertEquals(pre1970, rs.getObject("d32", LocalDate.class));
                assertEquals(timeVal, rs.getObject("tm", LocalTime.class));
                assertEquals(time64Val, rs.getObject("tm64", LocalTime.class));
                assertEquals(Timestamp.valueOf(dtLocal), rs.getTimestamp("dt"));
                assertEquals(dtLocal, rs.getObject("dt", LocalDateTime.class));
                assertEquals(dt64Instant, rs.getObject("dt64", Instant.class));
                assertTrue(dt64Offset.isEqual(rs.getObject("dt64", OffsetDateTime.class)));
                assertEquals(LocalDateTime.ofInstant(dt64Instant, ZoneOffset.UTC), rs.getObject("dt64", LocalDateTime.class));
                assertEquals(sampleUuid, rs.getObject("u", UUID.class));
                assertEquals("10.20.30.40", rs.getString("ip4"));
                assertEquals("2001:db8::1", rs.getString("ip6"));
                assertEquals("active", rs.getString("en"));
                assertTrue(rs.getString("arr").contains("alpha"));
                assertTrue(rs.getString("mp").contains("'k1':10"));
                assertEquals("('tuple_lbl',777)", rs.getString("tup"));
                assertTrue(rs.getString("js").contains("\"hello\""));

                // Row 2
                assertTrue(rs.next());
                assertEquals(Float.NEGATIVE_INFINITY, rs.getFloat("f32"));
                assertEquals(Double.POSITIVE_INFINITY, rs.getDouble("f64"));
                assertEquals(dec12Large, rs.getBigDecimal("dec12"));
                assertEquals(2, rs.getBigDecimal("dec12").scale());
                assertEquals(new BigDecimal("0.0000000000"), rs.getBigDecimal("dec38"));
                assertEquals(10, rs.getBigDecimal("dec38").scale());
                assertEquals("", rs.getString("s"));
                assertFalse(rs.wasNull());
                assertNull(rs.getString("ns"));
                assertTrue(rs.wasNull());
                assertEquals(8, rs.getBytes("fs").length);
                assertEquals(post2149, rs.getObject("d32", LocalDate.class));
                assertEquals(LocalTime.of(23, 59, 59, 999_999_000), rs.getObject("tm64", LocalTime.class));
                assertEquals(dt64Instant, rs.getObject("dt64", Instant.class));
                assertTrue(dt64Offset.isEqual(rs.getObject("dt64", OffsetDateTime.class)));
                assertEquals("paused", rs.getString("en"));

                // Row 3
                assertTrue(rs.next());
                assertEquals(Double.NEGATIVE_INFINITY, rs.getDouble("f64"));
                assertEquals(new BigDecimal("0.10"), rs.getBigDecimal("dec12"));
                assertEquals(2, rs.getBigDecimal("dec12").scale());
                assertEquals(new BigDecimal("-0.0000000001"), rs.getBigDecimal("dec38"));
                assertEquals("\\N", rs.getString("s"));
                assertFalse(rs.wasNull());
                assertEquals("", rs.getString("ns"));
                assertFalse(rs.wasNull());
                assertEquals(pre1970, rs.getObject("d32", LocalDate.class));
                assertEquals(Timestamp.valueOf(LocalDateTime.of(2026, 3, 20, 11, 22, 33, 654_321_000)), rs.getTimestamp("dt64"));
                assertFalse(rs.next());
            }

            // Verify lossless arbitrary non-UTF-8 binary bytes via getBytes and getObject(..., byte[].class)
            byte[] rawBin = new byte[]{(byte) 0xFF, 0x00, (byte) 0xFE, 0x0A, 0x09, 0x5C};
            try (PreparedStatement binPs = conn.prepareStatement("SELECT ? AS bin_col")) {
                binPs.setBytes(1, rawBin);
                try (ResultSet binRs = binPs.executeQuery()) {
                    assertTrue(binRs.next());
                    assertArrayEquals(rawBin, binRs.getBytes("bin_col"));
                    assertArrayEquals(rawBin, binRs.getObject("bin_col", byte[].class));
                }
            }

            // DatabaseMetaData.getColumns precision/scale/nullability verification on this table
            DatabaseMetaData md = conn.getMetaData();
            assertEquals("CoordinatorDB", md.getDatabaseProductName());
            assertFalse(md.getDatabaseProductVersion().isBlank());
            try (ResultSet cats = md.getCatalogs()) {
                assertEquals("TABLE_CAT", cats.getMetaData().getColumnLabel(1));
                assertFalse(cats.next());
            }
            Set<String> tableTypes = new HashSet<>();
            try (ResultSet tt = md.getTableTypes()) {
                while (tt.next()) {
                    tableTypes.add(tt.getString("TABLE_TYPE"));
                }
            }
            assertTrue(tableTypes.contains("TABLE"));
            assertTrue(tableTypes.contains("VIEW"));
            assertTrue(tableTypes.contains("SYSTEM TABLE"));

            Map<String, Integer> decDigits = new HashMap<>();
            Map<String, Integer> nullableMap = new HashMap<>();
            Map<String, Integer> dataTypeMap = new HashMap<>();
            try (ResultSet cols = md.getColumns(null, "default", table, "%")) {
                while (cols.next()) {
                    String colName = cols.getString("COLUMN_NAME");
                    decDigits.put(colName, cols.getInt("DECIMAL_DIGITS"));
                    nullableMap.put(colName, cols.getInt("NULLABLE"));
                    dataTypeMap.put(colName, cols.getInt("DATA_TYPE"));
                }
            }
            assertEquals(2, decDigits.get("dec12"));
            assertEquals(10, decDigits.get("dec38"));
            assertEquals(6, decDigits.get("dt64"));
            assertEquals(6, decDigits.get("tm64"));
            assertEquals(DatabaseMetaData.columnNullable, nullableMap.get("ns"));
            assertEquals(DatabaseMetaData.columnNoNulls, nullableMap.get("s"));
            assertEquals(Types.DECIMAL, dataTypeMap.get("dec12"));
            assertEquals(Types.DECIMAL, dataTypeMap.get("dec38"));
            assertEquals(Types.VARCHAR, dataTypeMap.get("ns"));
            assertEquals(Types.CHAR, dataTypeMap.get("fs"));
            assertEquals(Types.DATE, dataTypeMap.get("d32"));
            assertEquals(Types.TIME, dataTypeMap.get("tm64"));

            stmt.executeUpdate("DROP TABLE " + table);
        }
    }

    @Test
    void largeCoalescedBatchInsertAndEarlyClosedStreamingResultSet() throws Exception {
        String table = "jdbc_large_batch_" + System.nanoTime();
        int totalRows = 5_600; // crosses 5,000-row batch chunk boundary

        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE TABLE " + table + " ("
                    + "id Int64, note Nullable(String), amount Decimal(12, 2)"
                    + ") ORDER BY id");

            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                for (int i = 1; i <= totalRows; i++) {
                    ps.setLong(1, i);
                    if (i % 100 == 0) {
                        ps.setNull(2, Types.VARCHAR);
                    } else if (i % 7 == 0) {
                        ps.setString(2, "row'" + i + "\nline2\\N");
                    } else {
                        ps.setString(2, "item_" + i);
                    }
                    ps.setBigDecimal(3, new BigDecimal(i + ".99"));
                    ps.addBatch();
                }
                int[] counts = ps.executeBatch();
                assertEquals(totalRows, counts.length);
                for (int c : counts) {
                    assertEquals(Statement.SUCCESS_NO_INFO, c);
                }
            }

            assertEquals(totalRows, queryLong(stmt, "SELECT count() FROM " + table));

            // Spot-check across chunk boundary (1, 5000, 5001, 5600)
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT id, note, amount FROM " + table + " WHERE id IN (1, 7, 5000, 5001, 5600) ORDER BY id")) {
                assertTrue(rs.next());
                assertEquals(1L, rs.getLong(1));
                assertEquals("item_1", rs.getString(2));
                assertEquals(new BigDecimal("1.99"), rs.getBigDecimal(3));

                assertTrue(rs.next());
                assertEquals(7L, rs.getLong(1));
                assertEquals("row'7\nline2\\N", rs.getString(2));
                assertEquals(new BigDecimal("7.99"), rs.getBigDecimal(3));

                assertTrue(rs.next());
                assertEquals(5000L, rs.getLong(1));
                assertNull(rs.getString(2));
                assertTrue(rs.wasNull());
                assertEquals(new BigDecimal("5000.99"), rs.getBigDecimal(3));

                assertTrue(rs.next());
                assertEquals(5001L, rs.getLong(1));
                assertEquals("item_5001", rs.getString(2));
                assertEquals(new BigDecimal("5001.99"), rs.getBigDecimal(3));

                assertTrue(rs.next());
                assertEquals(5600L, rs.getLong(1));
                assertNull(rs.getString(2));
                assertTrue(rs.wasNull());
                assertEquals(new BigDecimal("5600.99"), rs.getBigDecimal(3));

                assertFalse(rs.next());
            }

            // Large streaming ResultSet (>= 20,000 rows): read 100 rows and close early, then reuse connection
            try (Statement streamStmt = conn.createStatement();
                 ResultSet rs = streamStmt.executeQuery(
                         "SELECT number, concat('payload_row_data_', to_string(number)) AS txt FROM numbers(25000)")) {
                int read = 0;
                while (read < 100 && rs.next()) {
                    assertEquals(read, rs.getLong(1));
                    assertEquals("payload_row_data_" + read, rs.getString(2));
                    read++;
                }
                assertEquals(100, read);
            }

            // Connection keep-alive must remain clean after early stream abort
            assertEquals(totalRows, queryLong(stmt, "SELECT count() FROM " + table));
            try (ResultSet rs = stmt.executeQuery("SELECT 'alive' AS ok")) {
                assertTrue(rs.next());
                assertEquals("alive", rs.getString("ok"));
            }

            // Early stream abort inside a stateful transactional session also leaves session usable
            conn.setAutoCommit(false);
            try (Statement txStreamStmt = conn.createStatement();
                 ResultSet rs = txStreamStmt.executeQuery("SELECT number FROM numbers(25000)")) {
                for (int i = 0; i < 100; i++) {
                    assertTrue(rs.next());
                    assertEquals(i, rs.getLong(1));
                }
            }
            assertEquals(totalRows, queryLong(stmt, "SELECT count() FROM " + table));
            conn.commit();
            conn.setAutoCommit(true);

            stmt.executeUpdate("DROP TABLE " + table);
        }
    }

    @Test
    void schemaSwitchingStrictJdbcRulesAndReadOnlySessionUse() throws Exception {
        String dbName = "jdbc_schema_db_" + System.nanoTime();
        try (Connection conn = DriverManager.getConnection(jdbcBaseUrl + "/default");
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE DATABASE " + dbName);

            // Strict JDBC 4.2 errors on live connection
            assertEquals("25000", assertThrows(SQLException.class, conn::commit).getSQLState());
            assertEquals("25000", assertThrows(SQLException.class, conn::rollback).getSQLState());
            assertEquals("25000", assertThrows(SQLException.class, () -> conn.setSavepoint("sp1")).getSQLState());
            assertThrows(SQLFeatureNotSupportedException.class,
                    () -> conn.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE));

            // setSchema / getSchema
            conn.setSchema(dbName);
            assertEquals(dbName, conn.getSchema());
            try (ResultSet rs = stmt.executeQuery("SELECT current_database()")) {
                assertTrue(rs.next());
                assertEquals(dbName, rs.getString(1));
            }

            // USE <db> switches back to default
            stmt.execute("USE default");
            assertEquals("default", conn.getSchema());

            // Read-only transactional session: setReadOnly(true) + setAutoCommit(false) + USE <db>
            conn.setReadOnly(true);
            conn.setAutoCommit(false);
            stmt.execute("USE " + dbName);
            assertEquals(dbName, conn.getSchema());
            try (ResultSet rs = stmt.executeQuery("SELECT current_database()")) {
                assertTrue(rs.next());
                assertEquals(dbName, rs.getString(1));
            }
            assertReadOnlyBlocked(stmt, "CREATE TABLE ro_tx_fail (id Int64) ORDER BY id");
            conn.rollback();
            conn.setAutoCommit(true);
            conn.setReadOnly(false);

            stmt.execute("USE default");
            stmt.executeUpdate("DROP DATABASE " + dbName);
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
        Path sibling = Path.of("..", "database", "target", "release", "coordinatordb").toAbsolutePath().normalize();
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
