package com.coordinatordb.jdbc;

import java.sql.SQLException;
import java.util.Objects;

/**
 * JDBC {@link SQLException} carrying CoordinatorDB v2.0 error metadata (numeric error code,
 * canonical error name, HTTP status, retryability, and {@link ErrorSubtype}).
 *
 * <p>Standard JDBC 4.2 callers may continue catching {@link SQLException} (and its standard
 * subclasses such as {@link java.sql.SQLTimeoutException},
 * {@link java.sql.SQLTransientConnectionException},
 * {@link java.sql.SQLNonTransientConnectionException},
 * {@link java.sql.SQLTransactionRollbackException},
 * {@link java.sql.SQLIntegrityConstraintViolationException}, and
 * {@link java.sql.SQLSyntaxErrorException}). Static helpers such as
 * {@link #errorSubtype(SQLException)} work uniformly across every exception thrown by this driver.
 */
public class CoordinatorException extends SQLException implements CoordinatorExceptions.ErrorMetadata {

    private static final long serialVersionUID = 1L;

    private final int httpStatus;
    private final String errorName;
    private final String serverMessage;
    private final ErrorSubtype subtype;
    private final boolean retryable;
    private final Long retryAfterMillis;

    CoordinatorException(
            String message,
            String sqlState,
            int vendorCode,
            int httpStatus,
            String errorName,
            String serverMessage,
            ErrorSubtype subtype,
            boolean retryable
    ) {
        this(message, sqlState, vendorCode, httpStatus, errorName, serverMessage, subtype, retryable, null);
    }

    CoordinatorException(
            String message,
            String sqlState,
            int vendorCode,
            int httpStatus,
            String errorName,
            String serverMessage,
            ErrorSubtype subtype,
            boolean retryable,
            Long retryAfterMillis
    ) {
        super(message, sqlState, vendorCode);
        this.httpStatus = httpStatus;
        this.errorName = errorName == null ? "" : errorName;
        this.serverMessage = serverMessage == null ? "" : serverMessage;
        this.subtype = Objects.requireNonNull(subtype, "subtype");
        this.retryable = retryable;
        this.retryAfterMillis = retryAfterMillis;
    }

    /** Returns the canonical CoordinatorDB v2.0 {@link ErrorSubtype} for this exception. */
    @Override
    public ErrorSubtype errorSubtype() {
        return subtype;
    }

    /** Returns the HTTP status code associated with this server error, or {@code 0} for client/local errors. */
    @Override
    public int getHttpStatus() {
        return httpStatus;
    }

    /** Returns the canonical UPPER_SNAKE server error name (e.g. {@code UNKNOWN_TABLE}), or {@code ""} if unparsed. */
    @Override
    public String getErrorName() {
        return errorName;
    }

    /** Returns the parsed server error detail message without the {@code CoordinatorDB::Exception [...]:} prefix. */
    @Override
    public String getServerMessage() {
        return serverMessage;
    }

    /** Returns {@code true} if the CoordinatorDB error code is marked retryable in the Client Contract. */
    @Override
    public boolean isRetryable() {
        return retryable;
    }

    /**
     * Returns the parsed HTTP {@code Retry-After} delay in milliseconds, or {@code null} if absent or unparseable.
     */
    @Override
    public Long getRetryAfterMillis() {
        return retryAfterMillis;
    }

    /**
     * Returns the canonical {@link ErrorSubtype} for any {@link SQLException} thrown by the driver.
     */
    public static ErrorSubtype errorSubtype(SQLException ex) {
        return ErrorSubtype.fromSQLException(ex);
    }

    /**
     * Returns the HTTP status code associated with {@code ex}, or {@code 0} if unavailable.
     */
    public static int httpStatus(SQLException ex) {
        if (ex instanceof CoordinatorExceptions.ErrorMetadata) {
            return ((CoordinatorExceptions.ErrorMetadata) ex).getHttpStatus();
        }
        return 0;
    }

    /**
     * Returns the canonical server error name associated with {@code ex}, or {@code ""} if unavailable.
     */
    public static String errorName(SQLException ex) {
        if (ex instanceof CoordinatorExceptions.ErrorMetadata) {
            return ((CoordinatorExceptions.ErrorMetadata) ex).getErrorName();
        }
        return "";
    }

    /**
     * Returns the parsed server error detail message associated with {@code ex}, or its standard message.
     */
    public static String serverMessage(SQLException ex) {
        if (ex == null) {
            return "";
        }
        if (ex instanceof CoordinatorExceptions.ErrorMetadata) {
            return ((CoordinatorExceptions.ErrorMetadata) ex).getServerMessage();
        }
        return ex.getMessage() == null ? "" : ex.getMessage();
    }

    /**
     * Returns {@code true} if {@code ex} represents a retryable CoordinatorDB server error.
     */
    public static boolean isRetryable(SQLException ex) {
        if (ex == null) {
            return false;
        }
        if (ex instanceof CoordinatorExceptions.ErrorMetadata) {
            return ((CoordinatorExceptions.ErrorMetadata) ex).isRetryable();
        }
        return CoordinatorExceptions.isRetryableCode(ex.getErrorCode());
    }

    /**
     * Returns the parsed HTTP {@code Retry-After} delay in milliseconds associated with {@code ex},
     * or {@code null} if the header was absent or unparseable.
     */
    public static Long retryAfterMillis(SQLException ex) {
        if (ex instanceof CoordinatorExceptions.ErrorMetadata) {
            return ((CoordinatorExceptions.ErrorMetadata) ex).getRetryAfterMillis();
        }
        return null;
    }
}
