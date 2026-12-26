package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;
import java.time.Instant;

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
        SQLException authRequired = CoordinatorExceptions.fromHttpError(
                401,
                "CoordinatorDB::Exception [code=5007 name=AUTHENTICATION_REQUIRED]: HTTP access requires Basic authentication"
        );
        assertInstanceOf(SQLNonTransientConnectionException.class, authRequired);
        assertEquals("28000", authRequired.getSQLState());
        assertEquals(5007, authRequired.getErrorCode());

        SQLException auth = CoordinatorExceptions.fromHttpError(
                401,
                "CoordinatorDB::Exception [code=5008 name=AUTHENTICATION_FAILED]: HTTP Basic authentication failed"
        );
        assertInstanceOf(SQLNonTransientConnectionException.class, auth);
        assertEquals("28000", auth.getSQLState());
        assertEquals(5008, auth.getErrorCode());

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

    @Test
    void mapsCanonicalServerErrorCodesToAccurateSqlStates() {
        assertErrorMapping(400, 1001, "SYNTAX_ERROR", "42601");
        assertErrorMapping(400, 1002, "UNKNOWN_TABLE", "42P01");
        assertErrorMapping(400, 1003, "UNKNOWN_COLUMN", "42703");
        assertErrorMapping(400, 1004, "UNKNOWN_DATABASE", "42P01");
        assertErrorMapping(400, 1006, "UNKNOWN_VIEW", "42P01");
        assertErrorMapping(400, 1008, "UNKNOWN_FUNCTION", "42883");
        assertErrorMapping(400, 1013, "UNSUPPORTED_FEATURE", "0A000");
        assertErrorMapping(400, 1014, "INVALID_TRANSACTION_STATE", "25000");
        assertErrorMapping(403, 1017, "READ_ONLY", "42501");
        assertErrorMapping(400, 1018, "TYPE_MISMATCH", "42804");
        assertErrorMapping(400, 1047, "ILLEGAL_DIVISION", "22012");
        assertErrorMapping(403, 1106, "ACCESS_DENIED", "42501");
        assertErrorMapping(409, 1110, "TRANSACTION_CONFLICT", "40001");
        assertErrorMapping(400, 1111, "UNKNOWN_SAVEPOINT", "3B001");
        assertErrorMapping(400, 4004, "CHECK_VIOLATION", "23514");
        assertErrorMapping(400, 4005, "UNIQUE_VIOLATION", "23505");
        assertErrorMapping(400, 4006, "FOREIGN_KEY_VIOLATION", "23503");
        assertErrorMapping(401, 5007, "AUTHENTICATION_REQUIRED", "28000");
        assertErrorMapping(401, 5008, "AUTHENTICATION_FAILED", "28000");
        assertErrorMapping(403, 5013, "ACCOUNT_DISABLED", "42501");
        assertErrorMapping(400, 6001, "QUERY_MEMORY_LIMIT_EXCEEDED", "53200");
        assertErrorMapping(400, 6002, "SERVER_MEMORY_LIMIT_EXCEEDED", "53200");
        assertErrorMapping(400, 6007, "QUERY_WAS_CANCELLED", "57014");
        assertErrorMapping(503, 6008, "ASYNC_INSERT_QUEUE_FULL", "53300");
        assertErrorMapping(504, 6009, "ASYNC_INSERT_TIMEOUT", "57014");
        assertErrorMapping(400, 6010, "BACKUP_WAS_CANCELLED", "57014");
        assertErrorMapping(503, 6011, "TOO_MANY_BACKUPS", "53300");
        assertErrorMapping(400, 6011, "TOO_MANY_BACKUPS", "53300");
    }

    @Test
    void mapsCoordinatorDb0139BackupAndRbacErrorCodes() {
        SQLException accountDisabled = CoordinatorExceptions.fromHttpError(
                403,
                "CoordinatorDB::Exception [code=5013 name=ACCOUNT_DISABLED]: User account is disabled"
        );
        assertEquals(CoordinatorExceptions.CODE_ACCOUNT_DISABLED, accountDisabled.getErrorCode());
        assertEquals("42501", accountDisabled.getSQLState());
        assertEquals(ErrorSubtype.PERMISSION, CoordinatorException.errorSubtype(accountDisabled));
        assertEquals(ErrorSubtype.PERMISSION, ErrorSubtype.classifyServerError(5013, 0));
        assertFalse(CoordinatorException.isRetryable(accountDisabled));

        SQLException tooManyBackups = CoordinatorExceptions.fromHttpError(
                503,
                "CoordinatorDB::Exception [code=6011 name=TOO_MANY_BACKUPS]: Too many concurrent backups"
        );
        assertInstanceOf(SQLTransientConnectionException.class, tooManyBackups);
        assertEquals(CoordinatorExceptions.CODE_TOO_MANY_BACKUPS, tooManyBackups.getErrorCode());
        assertEquals("53300", tooManyBackups.getSQLState());
        assertEquals(ErrorSubtype.RATE_LIMIT, CoordinatorException.errorSubtype(tooManyBackups));
        assertTrue(CoordinatorException.isRetryable(tooManyBackups));

        SQLException backupCancelled = CoordinatorExceptions.fromHttpError(
                400,
                "CoordinatorDB::Exception [code=6010 name=BACKUP_WAS_CANCELLED]: Backup was cancelled"
        );
        assertEquals(CoordinatorExceptions.CODE_BACKUP_WAS_CANCELLED, backupCancelled.getErrorCode());
        assertEquals("57014", backupCancelled.getSQLState());
        assertEquals(ErrorSubtype.RATE_LIMIT, CoordinatorException.errorSubtype(backupCancelled));
        assertFalse(CoordinatorException.isRetryable(backupCancelled));

        SQLException backupCorrupted = CoordinatorExceptions.fromHttpError(
                400,
                "CoordinatorDB::Exception [code=2004 name=BACKUP_CORRUPTED]: Corrupt manifest"
        );
        assertEquals(CoordinatorExceptions.CODE_BACKUP_CORRUPTED, backupCorrupted.getErrorCode());
        assertEquals(ErrorSubtype.COORDINATOR, CoordinatorException.errorSubtype(backupCorrupted));
        assertFalse(CoordinatorException.isRetryable(backupCorrupted));

        int[] sqlCodes = {
                CoordinatorExceptions.CODE_BACKUP_ALREADY_EXISTS,
                CoordinatorExceptions.CODE_BACKUP_NOT_FOUND,
                CoordinatorExceptions.CODE_BACKUP_TABLE_NOT_EMPTY,
                CoordinatorExceptions.CODE_BACKUP_DESTINATION_NOT_ALLOWED,
                CoordinatorExceptions.CODE_BACKUP_SCHEMA_MISMATCH,
                CoordinatorExceptions.CODE_USER_ALREADY_EXISTS,
                CoordinatorExceptions.CODE_UNKNOWN_USER,
                CoordinatorExceptions.CODE_ROLE_ALREADY_EXISTS,
                CoordinatorExceptions.CODE_UNKNOWN_ROLE,
                CoordinatorExceptions.CODE_ROLE_CYCLE,
                CoordinatorExceptions.CODE_INVALID_ACCESS_OPERATION
        };
        for (int code : sqlCodes) {
            SQLException ex = CoordinatorExceptions.fromHttpError(
                    400,
                    "CoordinatorDB::Exception [code=" + code + " name=TEST_CODE]: detail"
            );
            assertEquals(code, ex.getErrorCode());
            assertEquals(ErrorSubtype.SQL, CoordinatorException.errorSubtype(ex));
            assertFalse(CoordinatorException.isRetryable(ex));
        }
    }

    @Test
    void mapsJdbc42SubtypesAndV2ErrorSubtypes() {
        SQLException txConflict = CoordinatorExceptions.fromHttpError(
                409,
                "CoordinatorDB::Exception [code=1110 name=TRANSACTION_CONFLICT]: Write conflict on key 42"
        );
        assertInstanceOf(SQLTransactionRollbackException.class, txConflict);
        assertEquals(ErrorSubtype.TRANSACTION_CONFLICT, CoordinatorException.errorSubtype(txConflict));
        assertTrue(CoordinatorException.isRetryable(txConflict));

        SQLException unique = CoordinatorExceptions.fromHttpError(
                400,
                "CoordinatorDB::Exception [code=4005 name=UNIQUE_VIOLATION]: Duplicate key"
        );
        assertInstanceOf(SQLIntegrityConstraintViolationException.class, unique);
        assertEquals(ErrorSubtype.CONSTRAINT_VIOLATION, CoordinatorException.errorSubtype(unique));
        assertFalse(CoordinatorException.isRetryable(unique));

        SQLException syntax = CoordinatorExceptions.fromHttpError(
                400,
                "CoordinatorDB::Exception [code=1001 name=SYNTAX_ERROR]: Unexpected token"
        );
        assertInstanceOf(SQLSyntaxErrorException.class, syntax);
        assertEquals(ErrorSubtype.SQL, CoordinatorException.errorSubtype(syntax));

        SQLException asyncQueueFull = CoordinatorExceptions.fromHttpError(
                503,
                "CoordinatorDB::Exception [code=6008 name=ASYNC_INSERT_QUEUE_FULL]: Async insert queue full"
        );
        assertInstanceOf(SQLTransientConnectionException.class, asyncQueueFull);
        assertEquals(ErrorSubtype.RATE_LIMIT, CoordinatorException.errorSubtype(asyncQueueFull));
        assertFalse(CoordinatorException.isRetryable(asyncQueueFull));

        SQLException asyncTimeout = CoordinatorExceptions.fromHttpError(
                504,
                "CoordinatorDB::Exception [code=6009 name=ASYNC_INSERT_TIMEOUT]: Async insert timed out"
        );
        assertInstanceOf(SQLTimeoutException.class, asyncTimeout);
        assertEquals(ErrorSubtype.RATE_LIMIT, CoordinatorException.errorSubtype(asyncTimeout));
        assertFalse(CoordinatorException.isRetryable(asyncTimeout));

        SQLException failover = CoordinatorExceptions.fromHttpError(
                400,
                "CoordinatorDB::Exception [code=5010 name=NOT_METASTORE_LEADER]: Not leader"
        );
        CoordinatorException cdbEx = assertInstanceOf(CoordinatorException.class, failover);
        assertEquals(ErrorSubtype.CLUSTER_FAILOVER, cdbEx.errorSubtype());
        assertEquals("NOT_METASTORE_LEADER", cdbEx.getErrorName());
        assertEquals("Not leader", cdbEx.getServerMessage());
        assertEquals(400, cdbEx.getHttpStatus());
        assertTrue(cdbEx.isRetryable());

        // Non-server transport & client subtypes
        assertEquals(ErrorSubtype.CONNECTION, CoordinatorException.errorSubtype(
                CoordinatorExceptions.connectionFailed("refused", null)));
        assertEquals(ErrorSubtype.CONNECTION, CoordinatorException.errorSubtype(
                CoordinatorExceptions.ioFailed("reset", null)));
        assertEquals(ErrorSubtype.CONNECTION, CoordinatorException.errorSubtype(
                CoordinatorExceptions.timeout("read timeout", null)));
        assertEquals(ErrorSubtype.CLIENT, CoordinatorException.errorSubtype(
                CoordinatorExceptions.closed("Connection")));
        assertEquals(ErrorSubtype.CLIENT, CoordinatorException.errorSubtype(
                CoordinatorExceptions.invalidArgument("bad arg")));
        SQLFeatureNotSupportedException unsupported = CoordinatorExceptions.unsupported("foo");
        assertEquals(ErrorSubtype.CLIENT, CoordinatorException.errorSubtype(unsupported));

        // Precedence rules (401/403/409/503 take precedence over lower-priority codes)
        assertEquals(ErrorSubtype.AUTHENTICATION, ErrorSubtype.classifyServerError(1002, 401));
        assertEquals(ErrorSubtype.PERMISSION, ErrorSubtype.classifyServerError(1002, 403));
        assertEquals(ErrorSubtype.TRANSACTION_CONFLICT, ErrorSubtype.classifyServerError(1002, 409));
        assertEquals(ErrorSubtype.RATE_LIMIT, ErrorSubtype.classifyServerError(2000, 503));
        assertEquals(ErrorSubtype.COORDINATOR, ErrorSubtype.classifyServerError(0, 502));
        assertNull(CoordinatorException.errorSubtype(null));
    }

    @Test
    void parsesRetryAfterDeltaSecondsAndHttpDate() {
        Instant now = Instant.parse("2026-10-21T07:27:00Z");
        assertEquals(0L, CoordinatorExceptions.parseRetryAfterMillis("0", now));
        assertEquals(5000L, CoordinatorExceptions.parseRetryAfterMillis("5", now));
        assertEquals(120000L, CoordinatorExceptions.parseRetryAfterMillis(" 120 ", now));
        assertNull(CoordinatorExceptions.parseRetryAfterMillis("-1", now));
        assertNull(CoordinatorExceptions.parseRetryAfterMillis("abc", now));
        assertNull(CoordinatorExceptions.parseRetryAfterMillis("", now));
        assertNull(CoordinatorExceptions.parseRetryAfterMillis(null, now));

        // RFC 9110 IMF-fixdate (60 seconds in the future -> 60_000 ms; past -> 0 ms)
        assertEquals(60_000L, CoordinatorExceptions.parseRetryAfterMillis("Wed, 21 Oct 2026 07:28:00 GMT", now));
        assertEquals(0L, CoordinatorExceptions.parseRetryAfterMillis("Wed, 21 Oct 2026 07:26:00 GMT", now));

        SQLException ex = CoordinatorExceptions.fromHttpError(
                503,
                "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy",
                "5"
        );
        assertEquals(5000L, CoordinatorException.retryAfterMillis(ex));
        assertNull(CoordinatorException.retryAfterMillis(null));
    }

    private static void assertErrorMapping(int status, int code, String name, String expectedSqlState) {
        SQLException ex = CoordinatorExceptions.fromHttpError(
                status,
                "CoordinatorDB::Exception [code=" + code + " name=" + name + "]: test"
        );
        assertEquals(code, ex.getErrorCode(), name + " vendor code");
        assertEquals(expectedSqlState, ex.getSQLState(), name + " SQLState");
    }
}
