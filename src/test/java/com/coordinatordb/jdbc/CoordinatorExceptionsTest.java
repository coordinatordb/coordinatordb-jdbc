package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;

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
                "CoordinatorDB::Exception [code=1098 name=AUTHENTICATION_FAILED]: HTTP Basic authentication failed"
        );
        assertInstanceOf(SQLNonTransientConnectionException.class, auth);
        assertEquals("28000", auth.getSQLState());
        assertEquals(1098, auth.getErrorCode());

        SQLException timeout = CoordinatorExceptions.fromHttpError(
                504,
                "CoordinatorDB::Exception [code=6005 name=TIMEOUT_EXCEEDED]: Query timed out"
        );
        assertInstanceOf(SQLTimeoutException.class, timeout);
        assertEquals("57014", timeout.getSQLState());
        assertEquals(6005, timeout.getErrorCode());

        SQLException overloaded = CoordinatorExceptions.fromHttpError(
                503,
                "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: Too many concurrent queries"
        );
        assertInstanceOf(SQLTransientConnectionException.class, overloaded);
        assertEquals("53300", overloaded.getSQLState());
        assertEquals(6003, overloaded.getErrorCode());

        SQLException raw503 = CoordinatorExceptions.fromHttpError(503, "Service Unavailable");
        assertInstanceOf(SQLTransientConnectionException.class, raw503);
        assertEquals("53300", raw503.getSQLState());
        assertEquals(0, raw503.getErrorCode());
    }
}
