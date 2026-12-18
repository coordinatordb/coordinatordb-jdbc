package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TsvParserTest {

    @Test
    void parsesHeaderWithEscapedSingleQuotes() {
        String[] headers = TsvParser.parseHeaderLine("col1\tDateTime64(3, \\'UTC\\')\ta\\tb");
        assertArrayEquals(new String[]{"col1", "DateTime64(3, 'UTC')", "a\tb"}, headers);
    }

    @Test
    void distinguishesNullEmptyAndLiteralBackslashN() {
        CoordinatorColumnType[] types = {
                CoordinatorColumnType.parse("Nullable(String)"),
                CoordinatorColumnType.parse("String"),
                CoordinatorColumnType.parse("String")
        };
        String[] row = TsvParser.parseDataLine("\\N\t\t\\\\N", types);
        assertNull(row[0]);
        assertEquals("", row[1]);
        assertEquals("\\N", row[2]);
    }

    @Test
    void unescapesAllTsvControlCharactersForStrings() {
        CoordinatorColumnType[] types = {CoordinatorColumnType.parse("String")};
        String[] row = TsvParser.parseDataLine("a\\0b\\bc\\td\\ne\\ff\\rg\\'h\\\\i", types);
        assertEquals("a\0b\bc\td\ne\ff\rg'h\\i", row[0]);
    }

    @Test
    void preservesSingleColumnEmptyStringLine() {
        CoordinatorColumnType[] types = {CoordinatorColumnType.parse("String")};
        String[] row = TsvParser.parseDataLine("", types);
        assertEquals(1, row.length);
        assertEquals("", row[0]);
    }

    @Test
    void preservesCompositeArrayQuoting() {
        CoordinatorColumnType[] types = {CoordinatorColumnType.parse("Array(String)")};
        // In tsv.rs, Array(String) uses escape_quote=false, so ['it\'s'] is encoded as ['it\\'s'].
        String[] row = TsvParser.parseDataLine("['it\\\\'s']", types);
        assertEquals("['it\\'s']", row[0]);
    }
}
