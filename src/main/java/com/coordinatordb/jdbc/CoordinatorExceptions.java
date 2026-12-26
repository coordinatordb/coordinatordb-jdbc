package com.coordinatordb.jdbc;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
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
    static final int CODE_TOO_MANY_PARTS = 1091;
    static final int CODE_ACCESS_DENIED = 1106;
    static final int CODE_CONCURRENT_DDL = 1108;
    static final int CODE_TRANSACTION_CONFLICT = 1110;
    static final int CODE_UNKNOWN_SAVEPOINT = 1111;
    static final int CODE_BACKUP_ALREADY_EXISTS = 1131;
    static final int CODE_BACKUP_NOT_FOUND = 1132;
    static final int CODE_BACKUP_TABLE_NOT_EMPTY = 1133;
    static final int CODE_BACKUP_DESTINATION_NOT_ALLOWED = 1134;
    static final int CODE_BACKUP_SCHEMA_MISMATCH = 1135;
    static final int CODE_USER_ALREADY_EXISTS = 1136;
    static final int CODE_UNKNOWN_USER = 1137;
    static final int CODE_ROLE_ALREADY_EXISTS = 1138;
    static final int CODE_UNKNOWN_ROLE = 1139;
    static final int CODE_ROLE_CYCLE = 1140;
    static final int CODE_INVALID_ACCESS_OPERATION = 1142;
    static final int CODE_BACKUP_CORRUPTED = 2004;
    static final int CODE_CONSTRAINT_VIOLATION = 4000;
    static final int CODE_CHECK_VIOLATION = 4004;
    static final int CODE_UNIQUE_VIOLATION = 4005;
    static final int CODE_FOREIGN_KEY_VIOLATION = 4006;
    static final int CODE_AUTHENTICATION_REQUIRED = 5007;
    static final int CODE_AUTHENTICATION_FAILED = 5008;
    static final int CODE_NO_METASTORE_QUORUM = 5009;
    static final int CODE_NOT_METASTORE_LEADER = 5010;
    static final int CODE_SHARD_FAILOVER_IN_PROGRESS = 5011;
    static final int CODE_ACCOUNT_DISABLED = 5013;
    static final int CODE_QUERY_MEMORY_LIMIT_EXCEEDED = 6001;
    static final int CODE_SERVER_MEMORY_LIMIT_EXCEEDED = 6002;
    static final int CODE_TOO_MANY_QUERIES = 6003;
    static final int CODE_TOO_MANY_CONNECTIONS = 6004;
    static final int CODE_TIMEOUT_EXCEEDED = 6005;
    static final int CODE_QUERY_WAS_CANCELLED = 6007;
    static final int CODE_ASYNC_INSERT_QUEUE_FULL = 6008;
    static final int CODE_ASYNC_INSERT_TIMEOUT = 6009;
    static final int CODE_BACKUP_WAS_CANCELLED = 6010;
    static final int CODE_TOO_MANY_BACKUPS = 6011;

    interface ErrorMetadata {
        ErrorSubtype errorSubtype();

        int getHttpStatus();

        String getErrorName();

        String getServerMessage();

        boolean isRetryable();

        Long getRetryAfterMillis();
    }

    private CoordinatorExceptions() {
    }

    static SQLException fromHttpError(int statusCode, String body) {
        return fromHttpError(statusCode, body, null);
    }

    static SQLException fromHttpError(int statusCode, String body, String retryAfterHeader) {
        String trimmed = body == null ? "" : body.trim();
        int vendorCode = 0;
        String errorName = "";
        String serverMessage = trimmed.isEmpty() ? ("HTTP error " + statusCode) : trimmed;
        String message = serverMessage;

        Matcher matcher = ENGINE_ERROR.matcher(trimmed);
        if (matcher.find()) {
            vendorCode = parseIntSafe(matcher.group(1), 0);
            errorName = matcher.group(2);
            serverMessage = matcher.group(3).trim();
            message = trimmed;
        }

        String sqlState = mapSqlState(statusCode, vendorCode);
        ErrorSubtype subtype = ErrorSubtype.classifyServerError(vendorCode, statusCode);
        boolean retryable = isRetryableCode(vendorCode);
        Long retryAfterMillis = parseRetryAfterMillis(retryAfterHeader);

        if (statusCode == 401
                || vendorCode == CODE_AUTHENTICATION_REQUIRED
                || vendorCode == CODE_AUTHENTICATION_FAILED) {
            return new CoordinatorNonTransientConnectionException(
                    message, sqlState, vendorCode, statusCode, errorName, serverMessage, subtype, retryable, retryAfterMillis);
        }
        if (statusCode == 409 || vendorCode == CODE_TRANSACTION_CONFLICT) {
            return new CoordinatorTransactionRollbackException(
                    message, sqlState, vendorCode, statusCode, errorName, serverMessage, subtype, retryable, retryAfterMillis);
        }
        if (vendorCode >= 4000 && vendorCode <= 4999) {
            return new CoordinatorIntegrityConstraintViolationException(
                    message, sqlState, vendorCode, statusCode, errorName, serverMessage, subtype, retryable, retryAfterMillis);
        }
        if (statusCode == 504
                || vendorCode == CODE_TIMEOUT_EXCEEDED
                || vendorCode == CODE_ASYNC_INSERT_TIMEOUT) {
            return new CoordinatorTimeoutException(
                    message, sqlState, vendorCode, statusCode, errorName, serverMessage, subtype, retryable, retryAfterMillis);
        }
        if (statusCode == 503
                || vendorCode == CODE_TOO_MANY_QUERIES
                || vendorCode == CODE_TOO_MANY_CONNECTIONS
                || vendorCode == CODE_ASYNC_INSERT_QUEUE_FULL
                || vendorCode == CODE_TOO_MANY_BACKUPS) {
            return new CoordinatorTransientConnectionException(
                    message, sqlState, vendorCode, statusCode, errorName, serverMessage, subtype, retryable, retryAfterMillis);
        }
        if (vendorCode == CODE_SYNTAX_ERROR) {
            return new CoordinatorSyntaxErrorException(
                    message, sqlState, vendorCode, statusCode, errorName, serverMessage, subtype, retryable, retryAfterMillis);
        }
        return new CoordinatorException(
                message, sqlState, vendorCode, statusCode, errorName, serverMessage, subtype, retryable, retryAfterMillis);
    }

    /**
     * Parses an HTTP {@code Retry-After} header in either RFC 9110 format: non-negative integer
     * delta-seconds or IMF-fixdate HTTP-date. Returns {@code null} when absent, negative, or unparseable.
     */
    static Long parseRetryAfterMillis(String header) {
        return parseRetryAfterMillis(header, Instant.now());
    }

    static Long parseRetryAfterMillis(String header, Instant now) {
        if (header == null) {
            return null;
        }
        String trimmed = header.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        boolean allDigits = true;
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c < '0' || c > '9') {
                allDigits = false;
                break;
            }
        }
        if (allDigits) {
            try {
                long seconds = Long.parseLong(trimmed);
                if (seconds > Long.MAX_VALUE / 1000L) {
                    return Long.MAX_VALUE;
                }
                return seconds * 1000L;
            } catch (NumberFormatException e) {
                return null;
            }
        }
        try {
            Instant target = ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            long deltaMs = Duration.between(now != null ? now : Instant.now(), target).toMillis();
            return Math.max(0L, deltaMs);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    static boolean isRetryableCode(int vendorCode) {
        switch (vendorCode) {
            case CODE_TOO_MANY_PARTS:
            case CODE_CONCURRENT_DDL:
            case CODE_TRANSACTION_CONFLICT:
            case CODE_NO_METASTORE_QUORUM:
            case CODE_NOT_METASTORE_LEADER:
            case CODE_SHARD_FAILOVER_IN_PROGRESS:
            case CODE_TOO_MANY_QUERIES:
            case CODE_TOO_MANY_CONNECTIONS:
            case CODE_TIMEOUT_EXCEEDED:
            case CODE_TOO_MANY_BACKUPS:
                return true;
            default:
                return false;
        }
    }

    /** Pre-connect dial/DNS failure (SQLState 08001) — safe to fail over before bytes were sent. */
    static SQLException connectionFailed(String message, Throwable cause) {
        return new CoordinatorNonTransientConnectionException(message, "08001", ErrorSubtype.CONNECTION, cause);
    }

    /** Post-connect I/O failure (SQLState 08006) — NOT safe to fail over mutating writes. */
    static SQLException ioFailed(String message, Throwable cause) {
        return new CoordinatorNonTransientConnectionException(message, "08006", ErrorSubtype.CONNECTION, cause);
    }

    static SQLException timeout(String message, Throwable cause) {
        return new CoordinatorTimeoutException(message, "57014", ErrorSubtype.CONNECTION, cause);
    }

    static SQLException closed(String objectName) {
        String msg = objectName + " is closed";
        return new CoordinatorException(msg, "08003", 0, 0, "", msg, ErrorSubtype.CLIENT, false);
    }

    static SQLException invalidArgument(String message) {
        return new CoordinatorException(message, "22023", 0, 0, "", message, ErrorSubtype.CLIENT, false);
    }

    static SQLFeatureNotSupportedException unsupported(String feature) {
        return new CoordinatorFeatureNotSupportedException(
                "Not supported by CoordinatorDB JDBC driver: " + feature,
                "0A000"
        );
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
            case CODE_ACCOUNT_DISABLED:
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
            case CODE_ASYNC_INSERT_TIMEOUT:
            case CODE_BACKUP_WAS_CANCELLED:
                return "57014";
            case CODE_TOO_MANY_CONNECTIONS:
            case CODE_TOO_MANY_QUERIES:
            case CODE_ASYNC_INSERT_QUEUE_FULL:
            case CODE_TOO_MANY_BACKUPS:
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

    private static final class CoordinatorTimeoutException extends SQLTimeoutException implements ErrorMetadata {
        private static final long serialVersionUID = 1L;
        private final int httpStatus;
        private final String errorName;
        private final String serverMessage;
        private final ErrorSubtype subtype;
        private final boolean retryable;
        private final Long retryAfterMillis;

        CoordinatorTimeoutException(
                String message, String sqlState, int vendorCode,
                int httpStatus, String errorName, String serverMessage, ErrorSubtype subtype,
                boolean retryable, Long retryAfterMillis
        ) {
            super(message, sqlState, vendorCode);
            this.httpStatus = httpStatus;
            this.errorName = errorName;
            this.serverMessage = serverMessage;
            this.subtype = subtype;
            this.retryable = retryable;
            this.retryAfterMillis = retryAfterMillis;
        }

        CoordinatorTimeoutException(String message, String sqlState, ErrorSubtype subtype, Throwable cause) {
            super(message, sqlState, cause);
            this.httpStatus = 0;
            this.errorName = "";
            this.serverMessage = message == null ? "" : message;
            this.subtype = subtype;
            this.retryable = false;
            this.retryAfterMillis = null;
        }

        @Override public ErrorSubtype errorSubtype() { return subtype; }
        @Override public int getHttpStatus() { return httpStatus; }
        @Override public String getErrorName() { return errorName; }
        @Override public String getServerMessage() { return serverMessage; }
        @Override public boolean isRetryable() { return retryable; }
        @Override public Long getRetryAfterMillis() { return retryAfterMillis; }
    }

    private static final class CoordinatorTransientConnectionException
            extends SQLTransientConnectionException implements ErrorMetadata {
        private static final long serialVersionUID = 1L;
        private final int httpStatus;
        private final String errorName;
        private final String serverMessage;
        private final ErrorSubtype subtype;
        private final boolean retryable;
        private final Long retryAfterMillis;

        CoordinatorTransientConnectionException(
                String message, String sqlState, int vendorCode,
                int httpStatus, String errorName, String serverMessage, ErrorSubtype subtype,
                boolean retryable, Long retryAfterMillis
        ) {
            super(message, sqlState, vendorCode);
            this.httpStatus = httpStatus;
            this.errorName = errorName;
            this.serverMessage = serverMessage;
            this.subtype = subtype;
            this.retryable = retryable;
            this.retryAfterMillis = retryAfterMillis;
        }

        @Override public ErrorSubtype errorSubtype() { return subtype; }
        @Override public int getHttpStatus() { return httpStatus; }
        @Override public String getErrorName() { return errorName; }
        @Override public String getServerMessage() { return serverMessage; }
        @Override public boolean isRetryable() { return retryable; }
        @Override public Long getRetryAfterMillis() { return retryAfterMillis; }
    }

    private static final class CoordinatorNonTransientConnectionException
            extends SQLNonTransientConnectionException implements ErrorMetadata {
        private static final long serialVersionUID = 1L;
        private final int httpStatus;
        private final String errorName;
        private final String serverMessage;
        private final ErrorSubtype subtype;
        private final boolean retryable;
        private final Long retryAfterMillis;

        CoordinatorNonTransientConnectionException(
                String message, String sqlState, int vendorCode,
                int httpStatus, String errorName, String serverMessage, ErrorSubtype subtype,
                boolean retryable, Long retryAfterMillis
        ) {
            super(message, sqlState, vendorCode);
            this.httpStatus = httpStatus;
            this.errorName = errorName;
            this.serverMessage = serverMessage;
            this.subtype = subtype;
            this.retryable = retryable;
            this.retryAfterMillis = retryAfterMillis;
        }

        CoordinatorNonTransientConnectionException(
                String message, String sqlState, ErrorSubtype subtype, Throwable cause
        ) {
            super(message, sqlState, cause);
            this.httpStatus = 0;
            this.errorName = "";
            this.serverMessage = message == null ? "" : message;
            this.subtype = subtype;
            this.retryable = false;
            this.retryAfterMillis = null;
        }

        @Override public ErrorSubtype errorSubtype() { return subtype; }
        @Override public int getHttpStatus() { return httpStatus; }
        @Override public String getErrorName() { return errorName; }
        @Override public String getServerMessage() { return serverMessage; }
        @Override public boolean isRetryable() { return retryable; }
        @Override public Long getRetryAfterMillis() { return retryAfterMillis; }
    }

    private static final class CoordinatorTransactionRollbackException
            extends SQLTransactionRollbackException implements ErrorMetadata {
        private static final long serialVersionUID = 1L;
        private final int httpStatus;
        private final String errorName;
        private final String serverMessage;
        private final ErrorSubtype subtype;
        private final boolean retryable;
        private final Long retryAfterMillis;

        CoordinatorTransactionRollbackException(
                String message, String sqlState, int vendorCode,
                int httpStatus, String errorName, String serverMessage, ErrorSubtype subtype,
                boolean retryable, Long retryAfterMillis
        ) {
            super(message, sqlState, vendorCode);
            this.httpStatus = httpStatus;
            this.errorName = errorName;
            this.serverMessage = serverMessage;
            this.subtype = subtype;
            this.retryable = retryable;
            this.retryAfterMillis = retryAfterMillis;
        }

        @Override public ErrorSubtype errorSubtype() { return subtype; }
        @Override public int getHttpStatus() { return httpStatus; }
        @Override public String getErrorName() { return errorName; }
        @Override public String getServerMessage() { return serverMessage; }
        @Override public boolean isRetryable() { return retryable; }
        @Override public Long getRetryAfterMillis() { return retryAfterMillis; }
    }

    private static final class CoordinatorIntegrityConstraintViolationException
            extends SQLIntegrityConstraintViolationException implements ErrorMetadata {
        private static final long serialVersionUID = 1L;
        private final int httpStatus;
        private final String errorName;
        private final String serverMessage;
        private final ErrorSubtype subtype;
        private final boolean retryable;
        private final Long retryAfterMillis;

        CoordinatorIntegrityConstraintViolationException(
                String message, String sqlState, int vendorCode,
                int httpStatus, String errorName, String serverMessage, ErrorSubtype subtype,
                boolean retryable, Long retryAfterMillis
        ) {
            super(message, sqlState, vendorCode);
            this.httpStatus = httpStatus;
            this.errorName = errorName;
            this.serverMessage = serverMessage;
            this.subtype = subtype;
            this.retryable = retryable;
            this.retryAfterMillis = retryAfterMillis;
        }

        @Override public ErrorSubtype errorSubtype() { return subtype; }
        @Override public int getHttpStatus() { return httpStatus; }
        @Override public String getErrorName() { return errorName; }
        @Override public String getServerMessage() { return serverMessage; }
        @Override public boolean isRetryable() { return retryable; }
        @Override public Long getRetryAfterMillis() { return retryAfterMillis; }
    }

    private static final class CoordinatorSyntaxErrorException
            extends SQLSyntaxErrorException implements ErrorMetadata {
        private static final long serialVersionUID = 1L;
        private final int httpStatus;
        private final String errorName;
        private final String serverMessage;
        private final ErrorSubtype subtype;
        private final boolean retryable;
        private final Long retryAfterMillis;

        CoordinatorSyntaxErrorException(
                String message, String sqlState, int vendorCode,
                int httpStatus, String errorName, String serverMessage, ErrorSubtype subtype,
                boolean retryable, Long retryAfterMillis
        ) {
            super(message, sqlState, vendorCode);
            this.httpStatus = httpStatus;
            this.errorName = errorName;
            this.serverMessage = serverMessage;
            this.subtype = subtype;
            this.retryable = retryable;
            this.retryAfterMillis = retryAfterMillis;
        }

        @Override public ErrorSubtype errorSubtype() { return subtype; }
        @Override public int getHttpStatus() { return httpStatus; }
        @Override public String getErrorName() { return errorName; }
        @Override public String getServerMessage() { return serverMessage; }
        @Override public boolean isRetryable() { return retryable; }
        @Override public Long getRetryAfterMillis() { return retryAfterMillis; }
    }

    private static final class CoordinatorFeatureNotSupportedException
            extends SQLFeatureNotSupportedException implements ErrorMetadata {
        private static final long serialVersionUID = 1L;
        private final String serverMessage;

        CoordinatorFeatureNotSupportedException(String message, String sqlState) {
            super(message, sqlState);
            this.serverMessage = message == null ? "" : message;
        }

        @Override public ErrorSubtype errorSubtype() { return ErrorSubtype.CLIENT; }
        @Override public int getHttpStatus() { return 0; }
        @Override public String getErrorName() { return ""; }
        @Override public String getServerMessage() { return serverMessage; }
        @Override public boolean isRetryable() { return false; }
        @Override public Long getRetryAfterMillis() { return null; }
    }
}
