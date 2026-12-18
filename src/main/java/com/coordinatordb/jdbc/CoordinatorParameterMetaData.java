package com.coordinatordb.jdbc;

import java.sql.ParameterMetaData;
import java.sql.SQLException;
import java.sql.Types;

/**
 * Lightweight {@link ParameterMetaData} for {@link CoordinatorPreparedStatement}.
 */
final class CoordinatorParameterMetaData implements ParameterMetaData {

    private final int parameterCount;

    CoordinatorParameterMetaData(int parameterCount) {
        this.parameterCount = parameterCount;
    }

    @Override
    public int getParameterCount() {
        return parameterCount;
    }

    @Override
    public int isNullable(int param) throws SQLException {
        checkIndex(param);
        return parameterNullableUnknown;
    }

    @Override
    public boolean isSigned(int param) throws SQLException {
        checkIndex(param);
        return true;
    }

    @Override
    public int getPrecision(int param) throws SQLException {
        checkIndex(param);
        return 0;
    }

    @Override
    public int getScale(int param) throws SQLException {
        checkIndex(param);
        return 0;
    }

    @Override
    public int getParameterType(int param) throws SQLException {
        checkIndex(param);
        return Types.OTHER;
    }

    @Override
    public String getParameterTypeName(int param) throws SQLException {
        checkIndex(param);
        return "Dynamic";
    }

    @Override
    public String getParameterClassName(int param) throws SQLException {
        checkIndex(param);
        return Object.class.getName();
    }

    @Override
    public int getParameterMode(int param) throws SQLException {
        checkIndex(param);
        return parameterModeIn;
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) {
            return iface.cast(this);
        }
        throw new SQLException("Cannot unwrap to " + iface.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return iface != null && iface.isInstance(this);
    }

    private void checkIndex(int param) throws SQLException {
        if (param < 1 || param > parameterCount) {
            throw CoordinatorExceptions.invalidArgument(
                    "Parameter index out of range: " + param + " (expected 1.." + parameterCount + ")"
            );
        }
    }
}
