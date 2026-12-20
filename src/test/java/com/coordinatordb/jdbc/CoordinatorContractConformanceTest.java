package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies {@code coordinatordb-jdbc} compliance with the shared CoordinatorDB Client Contract
 * (canonical DSN rules, SQL lexing, TSV escaping, and error parsing shared across all SDKs).
 */
class CoordinatorContractConformanceTest {

    @Test
    void canonicalDsnRulesAndDurationParsing() throws Exception {
        CoordinatorConfig full = CoordinatorConfig.parse(
                "jdbc:coordinatordb://analyst:s%40cret@db.example.com:24702/analytics"
                        + "?read_only=on&connect_timeout=5s&query_timeout=30s&session_timeout=2m"
                        + "&path_prefix=/cdb&client_name=orders-svc",
                null
        );
        assertEquals("http", full.getScheme());
        assertEquals("db.example.com", full.getHost());
        assertEquals(24702, full.getPort());
        assertEquals("analytics", full.getDatabase());
        assertEquals("analyst", full.getUser());
        assertEquals("s@cret", full.getPassword());
        assertFalse(full.isSsl());
        assertTrue(full.isSslVerify());
        assertEquals(5_000, full.getConnectTimeoutMillis());
        assertEquals(30_000, full.getSocketTimeoutMillis());
        assertEquals(120, full.getSessionTimeoutSeconds());
        assertTrue(full.isReadOnly());
        assertEquals("/cdb", full.getPathPrefix());
        assertEquals("orders-svc", full.getClientName());

        // ssl=false with ssl_verify=false must stay plain HTTP on port 24702.
        CoordinatorConfig plainNoVerify = CoordinatorConfig.parse(
                "jdbc:coordinatordb://127.0.0.1:24702/default?ssl=off&ssl_verify=off",
                null
        );
        assertEquals("http", plainNoVerify.getScheme());
        assertFalse(plainNoVerify.isSsl());
        assertFalse(plainNoVerify.isSslVerify());
        assertEquals(24702, plainNoVerify.getPort());

        // sslCa implies ssl=true and default port 443 when ssl is not specified.
        CoordinatorConfig withCa = CoordinatorConfig.parse(
                "jdbc:coordinatordb://db.example.com/prod?ssl_ca=/tmp/ca.pem",
                null
        );
        assertEquals("https", withCa.getScheme());
        assertTrue(withCa.isSsl());
        assertEquals(443, withCa.getPort());

        // Invalid session_timeout=0 rejected.
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse(
                "jdbc:coordinatordb://127.0.0.1:24702/default?session_timeout=0", null
        ));
        // Multi-segment database path rejected.
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse(
                "jdbc:coordinatordb://127.0.0.1:24702/a/b", null
        ));

        // Multi-host cluster failover URL matches shared contract.
        CoordinatorConfig cluster = CoordinatorConfig.parse(
                "jdbc:coordinatordb://analyst:secret@node1:24702,node2:24703,[::1]:24704/analytics?session_timeout=90",
                null
        );
        assertEquals("analytics", cluster.getDatabase());
        assertEquals(90, cluster.getSessionTimeoutSeconds());
        assertEquals(3, cluster.getEndpoints().size());
        assertEquals("node1", cluster.getEndpoints().get(0).host);
        assertEquals(24702, cluster.getEndpoints().get(0).port);
        assertEquals("node2", cluster.getEndpoints().get(1).host);
        assertEquals(24703, cluster.getEndpoints().get(1).port);
        assertEquals("[::1]", cluster.getEndpoints().get(2).host);
        assertEquals(24704, cluster.getEndpoints().get(2).port);
    }

    @Test
    void sqlLexerMatchesSharedContract() {
        // Nested block comments, # line comments, and dollar-quoted strings
        assertTrue(SqlUtils.isResultQuery("  /* outer /* nested */ */ -- line\n (SELECT 1) UNION ALL (SELECT 2)"));
        assertTrue(SqlUtils.isResultQuery("# hash comment\nWITH x AS (SELECT 1) SELECT * FROM x"));
        assertFalse(SqlUtils.isResultQuery("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x"));
        assertTrue(SqlUtils.isResultQuery("INSERT INTO t VALUES (1) RETURNING id"));
        assertFalse(SqlUtils.isReadOnlyQuery("INSERT INTO t VALUES (1) RETURNING id"));
        assertTrue(SqlUtils.isResultQuery("UPDATE t SET x = 2 WHERE id = 1 RETURNING *"));
        assertFalse(SqlUtils.isReadOnlyQuery("UPDATE t SET x = 2 WHERE id = 1 RETURNING *"));
        assertTrue(SqlUtils.isResultQuery("DELETE FROM t WHERE id = 1 RETURNING id"));
        assertTrue(SqlUtils.isResultQuery("EXECUTE my_stmt(1)"));
        assertTrue(SqlUtils.isResultQuery("CALL my_proc(1)"));

        // Placeholders inside dollar-quoted strings, nested block comments, and # comments are ignored
        List<String> parts1 = SqlUtils.splitPlaceholders(
                "SELECT '?' AS q, /* ? /* ? */ */ id FROM t WHERE name = ? AND tag = $tag$has ? inside$tag$ AND score > ? -- ?\n# ?\n"
        );
        assertEquals(3, parts1.size()); // 2 placeholders

        List<String> parts2 = SqlUtils.splitPlaceholders("SELECT $$not a ? placeholder$$, ? + ?");
        assertEquals(3, parts2.size()); // 2 placeholders
    }

    @Test
    void tsvAndErrorParsingMatchesSharedContract() {
        assertEquals("a\tb\nc'd\\N\0e", TsvParser.unescape("a\\tb\\nc\\'d\\\\N\\0e", true));
        assertEquals("['it\\'s','ok']", TsvParser.unescape("['it\\'s','ok']", false));
        assertEquals("\\N", TsvParser.unescape("\\\\N", true));

        SQLException ex = CoordinatorExceptions.fromHttpError(
                409,
                "CoordinatorDB::Exception [code=1110 name=TRANSACTION_CONFLICT]: Write conflict on key 42"
        );
        assertEquals(1110, ex.getErrorCode());
        assertEquals("40001", ex.getSQLState());
    }
}
