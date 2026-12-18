package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;

import static org.junit.jupiter.api.Assertions.*;

class CoordinatorExceptionsTest {

    @Test
    void parsesCoordinatorDbErrorLine() {
        SQLException ex = CoordinatorExceptions.fromHttpError(
                400,
                "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table missing_tbl\n"
        );
        assertEquals(1002, ex.getErrorCode());
        assertEquals("42P01", ex.getSQLState());
        assertTrue(ex.getMessage().contains("Unknown table missing_tbl"));
    }

    @Test
    void mapsAuthAndTimeoutStatusesToSpecificSubclasses() {
        SQLException auth = CoordinatorExceptions.fromHttpError(
                401,
                "CoordinatorDB::Exception [code=5004 name=AUTHENTICATION_FAILED]: HTTP Basic authentication failed"
        );
        assertInstanceOf(SQLNonTransientConnectionException.class, auth);
        assertEquals("28000", auth.getSQLState());
        assertEquals(5004, auth.getErrorCode());

        SQLException timeout = CoordinatorExceptions.fromHttpError(
                504,
                "CoordinatorDB::Exception [code=6003 name=TIMEOUT_EXCEEDED]: Query timed out"
        );
        assertInstanceOf(SQLTimeoutException.class, timeout);
        assertEquals("57014", timeout.getSQLState());
    }
}
