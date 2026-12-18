package com.coordinatordb.jdbc;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Objects;

/**
 * JDBC {@link ResultSetMetaData} backed by CoordinatorDB column names and parsed {@link CoordinatorColumnType}s.
 */
final class CoordinatorResultSetMetaData implements ResultSetMetaData {

    private final String[] columnNames;
    private final CoordinatorColumnType[] columnTypes;

    CoordinatorResultSetMetaData(String[] columnNames, CoordinatorColumnType[] columnTypes) {
        this.columnNames = Objects.requireNonNull(columnNames, "columnNames");
        this.columnTypes = Objects.requireNonNull(columnTypes, "columnTypes");
        if (columnNames.length != columnTypes.length) {
            throw new IllegalArgumentException("Column names and types length mismatch");
        }
    }

    CoordinatorColumnType getColumnTypeInfo(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1];
    }

    CoordinatorColumnType[] getColumnTypesArray() {
        return columnTypes;
    }

    String[] getColumnNamesArray() {
        return columnNames;
    }

    @Override
    public int getColumnCount() {
        return columnNames.length;
    }

    @Override
    public boolean isAutoIncrement(int column) throws SQLException {
        checkColumnIndex(column);
        return false;
    }

    @Override
    public boolean isCaseSensitive(int column) throws SQLException {
        checkColumnIndex(column);
        return true;
    }

    @Override
    public boolean isSearchable(int column) throws SQLException {
        checkColumnIndex(column);
        return true;
    }

    @Override
    public boolean isCurrency(int column) throws SQLException {
        checkColumnIndex(column);
        return false;
    }

    @Override
    public int isNullable(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1].isNullable() ? columnNullable : columnNoNulls;
    }

    @Override
    public boolean isSigned(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1].isSigned();
    }

    @Override
    public int getColumnDisplaySize(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1].getDisplaySize();
    }

    @Override
    public String getColumnLabel(int column) throws SQLException {
        checkColumnIndex(column);
        return columnNames[column - 1];
    }

    @Override
    public String getColumnName(int column) throws SQLException {
        checkColumnIndex(column);
        return columnNames[column - 1];
    }

    @Override
    public String getSchemaName(int column) throws SQLException {
        checkColumnIndex(column);
        return "";
    }

    @Override
    public int getPrecision(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1].getPrecision();
    }

    @Override
    public int getScale(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1].getScale();
    }

    @Override
    public String getTableName(int column) throws SQLException {
        checkColumnIndex(column);
        return "";
    }

    @Override
    public String getCatalogName(int column) throws SQLException {
        checkColumnIndex(column);
        return "";
    }

    @Override
    public int getColumnType(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1].getJdbcType();
    }

    @Override
    public String getColumnTypeName(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1].getRawTypeName();
    }

    @Override
    public boolean isReadOnly(int column) throws SQLException {
        checkColumnIndex(column);
        return true;
    }

    @Override
    public boolean isWritable(int column) throws SQLException {
        checkColumnIndex(column);
        return false;
    }

    @Override
    public boolean isDefinitelyWritable(int column) throws SQLException {
        checkColumnIndex(column);
        return false;
    }

    @Override
    public String getColumnClassName(int column) throws SQLException {
        checkColumnIndex(column);
        return columnTypes[column - 1].getJavaClassName();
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

    private void checkColumnIndex(int column) throws SQLException {
        if (column < 1 || column > columnNames.length) {
            throw CoordinatorExceptions.invalidArgument(
                    "Column index out of range: " + column + " (expected 1.." + columnNames.length + ")"
            );
        }
    }
}
