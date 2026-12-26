package com.coordinatordb.jdbc;

import java.sql.SQLException;
import java.sql.SQLTimeoutException;

/**
 * Canonical CoordinatorDB v2.0 error subtypes defined by the CoordinatorDB Client Contract.
 */
public enum ErrorSubtype {
    AUTHENTICATION("authentication"),
    PERMISSION("permission"),
    TRANSACTION_CONFLICT("transaction_conflict"),
    CONSTRAINT_VIOLATION("constraint_violation"),
    RATE_LIMIT("rate_limit"),
    CLUSTER_FAILOVER("cluster_failover"),
    SQL("sql"),
    COORDINATOR("coordinator"),
    CONNECTION("connection"),
    CLIENT("client");

    private final String id;

    ErrorSubtype(String id) {
        this.id = id;
    }

    /**
     * Returns the canonical snake_case subtype identifier from the CoordinatorDB Client Contract v2.0.
     */
    public String id() {
        return id;
    }

    /**
     * Classifies a CoordinatorDB server error deterministically using the strict top-to-bottom
     * precedence rules defined in Client Contract v2.0 Section 9.5.
     *
     * @param errorCode  parsed numeric CoordinatorDB server error code ({@code 0} if unparsed)
     * @param httpStatus HTTP response status code ({@code 0} if unknown)
     * @return canonical server error subtype
     */
    public static ErrorSubtype classifyServerError(int errorCode, int httpStatus) {
        // 1. authentication
        if (errorCode == CoordinatorExceptions.CODE_AUTHENTICATION_REQUIRED
                || errorCode == CoordinatorExceptions.CODE_AUTHENTICATION_FAILED
                || httpStatus == 401) {
            return AUTHENTICATION;
        }
        // 2. permission
        if (errorCode == CoordinatorExceptions.CODE_READ_ONLY
                || errorCode == CoordinatorExceptions.CODE_ACCESS_DENIED
                || errorCode == CoordinatorExceptions.CODE_ACCOUNT_DISABLED
                || httpStatus == 403) {
            return PERMISSION;
        }
        // 3. transaction_conflict
        if (errorCode == CoordinatorExceptions.CODE_TRANSACTION_CONFLICT
                || httpStatus == 409) {
            return TRANSACTION_CONFLICT;
        }
        // 4. constraint_violation
        if (errorCode >= 4000 && errorCode <= 4999) {
            return CONSTRAINT_VIOLATION;
        }
        // 5. rate_limit
        if (errorCode == CoordinatorExceptions.CODE_TOO_MANY_PARTS
                || (errorCode >= 6000 && errorCode <= 6999)
                || httpStatus == 503
                || httpStatus == 504) {
            return RATE_LIMIT;
        }
        // 6. cluster_failover
        if (errorCode == CoordinatorExceptions.CODE_NO_METASTORE_QUORUM
                || errorCode == CoordinatorExceptions.CODE_NOT_METASTORE_LEADER
                || errorCode == CoordinatorExceptions.CODE_SHARD_FAILOVER_IN_PROGRESS) {
            return CLUSTER_FAILOVER;
        }
        // 7. sql
        if (errorCode >= 1000 && errorCode <= 1999) {
            return SQL;
        }
        // 8. coordinator
        return COORDINATOR;
    }

    /**
     * Returns the canonical {@link ErrorSubtype} for a JDBC {@link SQLException} thrown by
     * the CoordinatorDB JDBC driver, or infers it from standard SQLState / vendor code metadata.
     *
     * @param ex SQL exception to classify (may be {@code null})
     * @return error subtype, or {@code null} when {@code ex} is {@code null}
     */
    public static ErrorSubtype fromSQLException(SQLException ex) {
        if (ex == null) {
            return null;
        }
        if (ex instanceof CoordinatorExceptions.ErrorMetadata) {
            return ((CoordinatorExceptions.ErrorMetadata) ex).errorSubtype();
        }
        int code = ex.getErrorCode();
        if (code > 0) {
            return classifyServerError(code, 0);
        }
        String state = ex.getSQLState();
        if ("28000".equals(state)) {
            return AUTHENTICATION;
        }
        if ("42501".equals(state)) {
            return PERMISSION;
        }
        if ("40001".equals(state)) {
            return TRANSACTION_CONFLICT;
        }
        if (state != null && state.startsWith("23")) {
            return CONSTRAINT_VIOLATION;
        }
        if ("53300".equals(state) || "53200".equals(state)) {
            return RATE_LIMIT;
        }
        if ("08001".equals(state) || "08006".equals(state)) {
            return CONNECTION;
        }
        if ("08003".equals(state) || "22023".equals(state) || "0A000".equals(state) || "25000".equals(state)) {
            return CLIENT;
        }
        if (ex instanceof SQLTimeoutException) {
            return CONNECTION;
        }
        return COORDINATOR;
    }
}
