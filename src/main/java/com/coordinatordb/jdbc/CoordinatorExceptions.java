package com.coordinatordb.jdbc;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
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

    private CoordinatorExceptions() {
    }

    static SQLException fromHttpError(int statusCode, String body) {
        String trimmed = body == null ? "" : body.trim();
        int vendorCode = statusCode;
        String errorName = "";
        String message = trimmed.isEmpty() ? ("HTTP error " + statusCode) : trimmed;

        Matcher matcher = ENGINE_ERROR.matcher(trimmed);
        if (matcher.find()) {
            vendorCode = parseIntSafe(matcher.group(1), statusCode);
            errorName = matcher.group(2);
            message = trimmed;
        }

        String sqlState = mapSqlState(statusCode, vendorCode, errorName);
        if (statusCode == 504 || "TIMEOUT_EXCEEDED".equals(errorName)) {
            return new SQLTimeoutException(message, sqlState, vendorCode);
        }
        if (statusCode == 401 || statusCode == 503) {
            return new SQLNonTransientConnectionException(message, sqlState, vendorCode);
        }
        return new SQLException(message, sqlState, vendorCode);
    }

    static SQLException connectionFailed(String message, Throwable cause) {
        return new SQLNonTransientConnectionException(message, "08001", cause);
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

    private static String mapSqlState(int statusCode, int vendorCode, String errorName) {
        switch (errorName) {
            case "SYNTAX_ERROR":
                return "42601";
            case "UNKNOWN_TABLE":
            case "UNKNOWN_DATABASE":
                return "42P01";
            case "UNKNOWN_COLUMN":
            case "UNKNOWN_IDENTIFIER":
                return "42703";
            case "UNKNOWN_FUNCTION":
                return "42883";
            case "AUTHENTICATION_REQUIRED":
            case "AUTHENTICATION_FAILED":
                return "28000";
            case "ACCESS_DENIED":
            case "READ_ONLY":
                return "42501";
            case "TRANSACTION_CONFLICT":
                return "40001";
            case "INVALID_TRANSACTION_STATE":
                return "25000";
            case "TIMEOUT_EXCEEDED":
            case "QUERY_WAS_CANCELLED":
                return "57014";
            case "TOO_MANY_CONNECTIONS":
            case "TOO_MANY_QUERIES":
                return "53300";
            case "UNSUPPORTED_FEATURE":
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
