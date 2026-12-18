package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.*;

class CoordinatorColumnTypeTest {

    @Test
    void mapsScalarTypesAccurately() {
        CoordinatorColumnType i64 = CoordinatorColumnType.parse("Int64");
        assertEquals(Types.BIGINT, i64.getJdbcType());
        assertFalse(i64.isNullable());
        assertTrue(i64.isSigned());
        assertFalse(i64.isStringTsvValue());

        CoordinatorColumnType u64 = CoordinatorColumnType.parse("UInt64");
        assertEquals(Types.NUMERIC, u64.getJdbcType());
        assertFalse(u64.isSigned());
        assertEquals(20, u64.getPrecision());

        CoordinatorColumnType dec = CoordinatorColumnType.parse("Decimal(18, 4)");
        assertEquals(Types.DECIMAL, dec.getJdbcType());
        assertEquals(18, dec.getPrecision());
        assertEquals(4, dec.getScale());

        CoordinatorColumnType str = CoordinatorColumnType.parse("Nullable(LowCardinality(String))");
        assertEquals(Types.VARCHAR, str.getJdbcType());
        assertTrue(str.isNullable());
        assertTrue(str.isStringTsvValue());

        CoordinatorColumnType fs = CoordinatorColumnType.parse("FixedString(16)");
        assertEquals(Types.CHAR, fs.getJdbcType());
        assertEquals(16, fs.getPrecision());
        assertTrue(fs.isStringTsvValue());

        CoordinatorColumnType dt64 = CoordinatorColumnType.parse("DateTime64(6, 'UTC')");
        assertEquals(Types.TIMESTAMP_WITH_TIMEZONE, dt64.getJdbcType());
        assertEquals(6, dt64.getScale());
        assertEquals(ZoneId.of("UTC"), dt64.getTimezone());

        CoordinatorColumnType nothing = CoordinatorColumnType.parse("Nullable(Nothing)");
        assertEquals(Types.NULL, nothing.getJdbcType());
        assertTrue(nothing.isNullable());

        CoordinatorColumnType agg = CoordinatorColumnType.parse("SimpleAggregateFunction(max, String)");
        assertEquals(Types.VARCHAR, agg.getJdbcType());
        assertTrue(agg.isStringTsvValue());
    }
}
