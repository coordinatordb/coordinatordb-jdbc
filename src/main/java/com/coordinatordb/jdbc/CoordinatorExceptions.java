package com.coordinatordb.jdbc;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Factory and parser for JDBC {@link SQLException} instances mapped from CoordinatorDB HTTP errors.
 */
final class CoordinatorExceptions {

    private static final Pattern ENGINE_ERROR = Pattern.compile(
            "CoordinatorDB::Exception\\s+\\[code=(\\d+)\\s+name=([A-Z0-9_]+)\\]:\\s*(.*)",
            Pattern.DOTALL
    );

    // Canonical CoordinatorDB numeric error codes (coordinator-types/src/error_code.rs & spec/error_codes.json).
    static final int CODE_SYNTAX_ERROR = 1001;
    static final int CODE_UNKNOWN_TABLE = 1002;
    static final int CODE_UNKNOWN_COLUMN = 1003;
    static final int CODE_UNKNOWN_DATABASE = 1004;
    static final int CODE_UNKNOWN_INDEX = 1005;
    static final int CODE_UNKNOWN_VIEW = 1006;
    static final int CODE_UNKNOWN_FUNCTION = 1008;
    static final int CODE_OBJECT_ALREADY_EXISTS = 1010;
    static final int CODE_AMBIGUOUS_COLUMN = 1011;
    static final int CODE_INVALID_ARGUMENT = 1012;
    static final int CODE_UNSUPPORTED_FEATURE = 1013;
    static final int CODE_INVALID_TRANSACTION_STATE = 1014;
    static final int CODE_READ_ONLY = 1017;
    static final int CODE_TYPE_MISMATCH = 1018;
    static final int CODE_ILLEGAL_DIVISION = 1047;
    static final int CODE_ACCESS_DENIED = 1106;
    static final int CODE_TRANSACTION_CONFLICT = 1110;
    static final int CODE_UNKNOWN_SAVEPOINT = 1111;
    static final int CODE_CHECK_VIOLATION = 4004;
    static final int CODE_UNIQUE_VIOLATION = 4005;
    static final int CODE_FOREIGN_KEY_VIOLATION = 4006;
    static final int CODE_AUTHENTICATION_REQUIRED = 5007;
    static final int CODE_AUTHENTICATION_FAILED = 5008;
    static final int CODE_NO_METASTORE_QUORUM = 5009;
    static final int CODE_NOT_METASTORE_LEADER = 5010;
    static final int CODE_SHARD_FAILOVER_IN_PROGRESS = 5011;
    static final int CODE_QUERY_MEMORY_LIMIT_EXCEEDED = 6001;
    static final int CODE_SERVER_MEMORY_LIMIT_EXCEEDED = 6002;
    static final int CODE_TOO_MANY_QUERIES = 6003;
    static final int CODE_TOO_MANY_CONNECTIONS = 6004;
    static final int CODE_TIMEOUT_EXCEEDED = 6005;
    static final int CODE_QUERY_WAS_CANCELLED = 6007;

    private CoordinatorExceptions() {
    }

    static SQLException fromHttpError(int statusCode, String body) {
        String trimmed = body == null ? "" : body.trim();
        int vendorCode = 0;
        String message = trimmed.isEmpty() ? ("HTTP error " + statusCode) : trimmed;

        Matcher matcher = ENGINE_ERROR.matcher(trimmed);
        if (matcher.find()) {
            vendorCode = parseIntSafe(matcher.group(1), 0);
            message = trimmed;
        }

        String sqlState = mapSqlState(statusCode, vendorCode);
        if (statusCode == 504 || vendorCode == CODE_TIMEOUT_EXCEEDED) {
            return new SQLTimeoutException(message, sqlState, vendorCode);
        }
        if (statusCode == 503 || vendorCode == CODE_TOO_MANY_QUERIES || vendorCode == CODE_TOO_MANY_CONNECTIONS) {
            return new SQLTransientConnectionException(message, sqlState, vendorCode);
        }
        if (statusCode == 401 || vendorCode == CODE_AUTHENTICATION_REQUIRED || vendorCode == CODE_AUTHENTICATION_FAILED) {
            return new SQLNonTransientConnectionException(message, sqlState, vendorCode);
        }
        return new SQLException(message, sqlState, vendorCode);
    }

    /** Pre-connect dial/DNS failure (SQLState 08001) — safe to fail over before bytes were sent. */
    static SQLException connectionFailed(String message, Throwable cause) {
        return new SQLNonTransientConnectionException(message, "08001", cause);
    }

    /** Post-connect I/O failure (SQLState 08006) — NOT safe to fail over mutating writes. */
    static SQLException ioFailed(String message, Throwable cause) {
        return new SQLNonTransientConnectionException(message, "08006", cause);
    }

    static SQLException timeout(String message, Throwable cause) {
        return new SQLTimeoutException(message, "57014", cause);
    }

    static SQLException closed(String objectName) {
        return new SQLException(objectName + " is closed", "08003");
    }

    static SQLException invalidArgument(String message) {
        return new SQLException(message, "22023");
    }

    static SQLFeatureNotSupportedException unsupported(String feature) {
        return new SQLFeatureNotSupportedException("Not supported by CoordinatorDB JDBC driver: " + feature, "0A000");
    }

    private static String mapSqlState(int statusCode, int vendorCode) {
        switch (vendorCode) {
            case CODE_SYNTAX_ERROR:
                return "42601";
            case CODE_UNKNOWN_TABLE:
            case CODE_UNKNOWN_VIEW:
            case CODE_UNKNOWN_DATABASE:
                return "42P01";
            case CODE_UNKNOWN_COLUMN:
                return "42703";
            case CODE_UNKNOWN_INDEX:
                return "42704";
            case CODE_UNKNOWN_FUNCTION:
                return "42883";
            case CODE_OBJECT_ALREADY_EXISTS:
                return "42P07";
            case CODE_AMBIGUOUS_COLUMN:
                return "42702";
            case CODE_INVALID_ARGUMENT:
                return "22023";
            case CODE_TYPE_MISMATCH:
                return "42804";
            case CODE_ILLEGAL_DIVISION:
                return "22012";
            case CODE_AUTHENTICATION_REQUIRED:
            case CODE_AUTHENTICATION_FAILED:
                return "28000";
            case CODE_ACCESS_DENIED:
            case CODE_READ_ONLY:
                return "42501";
            case CODE_TRANSACTION_CONFLICT:
                return "40001";
            case CODE_INVALID_TRANSACTION_STATE:
                return "25000";
            case CODE_UNKNOWN_SAVEPOINT:
                return "3B001";
            case CODE_CHECK_VIOLATION:
                return "23514";
            case CODE_UNIQUE_VIOLATION:
                return "23505";
            case CODE_FOREIGN_KEY_VIOLATION:
                return "23503";
            case CODE_QUERY_MEMORY_LIMIT_EXCEEDED:
            case CODE_SERVER_MEMORY_LIMIT_EXCEEDED:
                return "53200";
            case CODE_TIMEOUT_EXCEEDED:
            case CODE_QUERY_WAS_CANCELLED:
                return "57014";
            case CODE_TOO_MANY_CONNECTIONS:
            case CODE_TOO_MANY_QUERIES:
                return "53300";
            case CODE_UNSUPPORTED_FEATURE:
                return "0A000";
            default:
                break;
        }
        if (vendorCode >= 4000 && vendorCode < 5000) {
            return "23000";
        }
        if (statusCode == 401) {
            return "28000";
        }
        if (statusCode == 403) {
            return "42501";
        }
        if (statusCode == 409) {
            return "40001";
        }
        if (statusCode == 503) {
            return "53300";
        }
        if (statusCode == 504) {
            return "57014";
        }
        if (statusCode >= 500) {
            return "08006";
        }
        return "HY000";
    }

    private static int parseIntSafe(String text, int fallback) {
        try {
            return Integer.parseInt(text);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
