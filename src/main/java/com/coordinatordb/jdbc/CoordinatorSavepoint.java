package com.coordinatordb.jdbc;

import java.sql.SQLException;
import java.sql.Savepoint;

/**
 * JDBC {@link Savepoint} backed by CoordinatorDB's {@code SAVEPOINT} /
 * {@code ROLLBACK TO SAVEPOINT} / {@code RELEASE SAVEPOINT} statements.
 */
final class CoordinatorSavepoint implements Savepoint {

    private final CoordinatorConnection owner;
    private final int id;
    private final String name;
    private final String sqlIdentifier;

    CoordinatorSavepoint(CoordinatorConnection owner, int id) {
        this.owner = owner;
        this.id = id;
        this.name = null;
        this.sqlIdentifier = "cdb_sp_" + id;
    }

    CoordinatorSavepoint(CoordinatorConnection owner, String name) {
        this.owner = owner;
        this.id = -1;
        this.name = name;
        this.sqlIdentifier = SqlUtils.quoteIdentifier(name);
    }

    boolean belongsTo(CoordinatorConnection connection) {
        return this.owner == connection;
    }

    String getSqlIdentifier() {
        return sqlIdentifier;
    }

    @Override
    public int getSavepointId() throws SQLException {
        if (name != null) {
            throw new SQLException("Named savepoint does not have a numeric ID", "22023");
        }
        return id;
    }

    @Override
    public String getSavepointName() throws SQLException {
        if (name == null) {
            throw new SQLException("Unnamed savepoint does not have a name", "22023");
        }
        return name;
    }
}
