package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class SqlUtilsTest {

    @Test
    void detectsLeadingKeywordThroughComments() {
        assertEquals("SELECT", SqlUtils.leadingKeyword("  -- hello\n/* block */ SELECT 1"));
        assertEquals("WITH", SqlUtils.leadingKeyword("WITH cte AS (SELECT 1) SELECT * FROM cte"));
        assertEquals("CREATE", SqlUtils.leadingKeyword("CREATE TABLE t (id UInt64) ORDER BY id"));
        assertEquals("SELECT", SqlUtils.leadingKeyword("(SELECT 1) UNION ALL (SELECT 2)"));
    }

    @Test
    void appendsTsvWithTypesOnlyToResultQueriesWithoutExistingFormat() {
        assertEquals(
                "SELECT 1\nFORMAT tsv_with_column_names_and_types",
                SqlUtils.prepareForTsvWithTypes("SELECT 1;")
        );
        assertEquals(
                "SELECT 1\nFORMAT tsv_with_column_names_and_types",
                SqlUtils.prepareForTsvWithTypes("SELECT 1 -- trailing comment")
        );
        assertEquals(
                "SELECT 1 FORMAT json_lines",
                SqlUtils.prepareForTsvWithTypes("SELECT 1 FORMAT json_lines")
        );
        assertEquals(
                "CREATE TABLE t (id UInt64) ORDER BY id",
                SqlUtils.prepareForTsvWithTypes("CREATE TABLE t (id UInt64) ORDER BY id")
        );
        assertEquals(
                "INSERT INTO t VALUES (1, 'a')",
                SqlUtils.prepareForTsvWithTypes("INSERT INTO t VALUES (1, 'a')")
        );
    }

    @Test
    void parsesUseDatabaseStatements() {
        assertEquals("analytics", SqlUtils.parseUseDatabase("USE analytics"));
        assertEquals("analytics", SqlUtils.parseUseDatabase("  use `analytics` ; -- switch"));
        assertEquals("my db", SqlUtils.parseUseDatabase("USE \"my db\";"));
        assertNull(SqlUtils.parseUseDatabase("SELECT * FROM users"));
        assertNull(SqlUtils.parseUseDatabase("USE a; SELECT 1"));
    }

    @Test
    void splitsPlaceholdersIgnoringStringsAndComments() {
        String sql = "SELECT 'a?b', \"col?\", `id?` -- ? comment\n/* ? */ FROM t WHERE a = ? AND b = ?";
        List<String> parts = SqlUtils.splitPlaceholders(sql);
        assertEquals(3, parts.size());
        assertEquals("SELECT 'a?b', \"col?\", `id?` -- ? comment\n/* ? */ FROM t WHERE a = ", parts.get(0));
        assertEquals(" AND b = ", parts.get(1));
        assertEquals("", parts.get(2));
    }

    @Test
    void formatsSqlLiteralsSafely() throws SQLException {
        assertEquals("NULL", SqlUtils.formatLiteral(null));
        assertEquals("true", SqlUtils.formatLiteral(true));
        assertEquals("42", SqlUtils.formatLiteral(42));
        assertEquals("42", SqlUtils.formatLiteral(new BigDecimal("42")));
        assertEquals("CAST('123.45' AS Decimal(5, 2))", SqlUtils.formatLiteral(new BigDecimal("123.45")));
        assertEquals("CAST('19.99' AS Decimal(4, 2))", SqlUtils.formatLiteral(new BigDecimal("19.99")));
        assertEquals("CAST('nan' AS Float64)", SqlUtils.formatLiteral(Double.NaN));
        assertEquals("CAST('inf' AS Float64)", SqlUtils.formatLiteral(Double.POSITIVE_INFINITY));
        assertEquals("CAST('-inf' AS Float32)", SqlUtils.formatLiteral(Float.NEGATIVE_INFINITY));
        assertEquals("'it\\'s\\\\a\\nb\\tc'", SqlUtils.formatLiteral("it's\\a\nb\tc"));
        assertEquals("to_date('2026-01-15')", SqlUtils.formatLiteral(Date.valueOf(LocalDate.of(2026, 1, 15))));
        assertEquals("to_date32('1950-05-15')", SqlUtils.formatLiteral(LocalDate.of(1950, 5, 15)));
        assertEquals("to_date32('2200-01-01')", SqlUtils.formatLiteral(LocalDate.of(2200, 1, 1)));
        assertEquals(
                "CAST('1950-05-15 12:34:56' AS DateTime64(0, 'UTC'))",
                SqlUtils.formatLiteral(LocalDateTime.of(1950, 5, 15, 12, 34, 56))
        );
        assertEquals(
                "CAST('2026-01-15 12:34:56' AS DateTime('UTC'))",
                SqlUtils.formatLiteral(Timestamp.valueOf(LocalDateTime.of(2026, 1, 15, 12, 34, 56)))
        );
        UUID uuid = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
        assertEquals("to_uuid('550e8400-e29b-41d4-a716-446655440000')", SqlUtils.formatLiteral(uuid));
    }

    @Test
    void quotesLikePatternsPreservingWildcardsAndEscapes() {
        assertEquals("'database\\_%'", SqlUtils.quoteLikePattern("database\\_%"));
        assertEquals("'a\\'b%'", SqlUtils.quoteLikePattern("a'b%"));
    }
}
