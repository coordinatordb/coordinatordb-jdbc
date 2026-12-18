package com.coordinatordb.jdbc;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * Official JDBC {@link Driver} entry point for CoordinatorDB.
 *
 * <p>Registered automatically via {@code META-INF/services/java.sql.Driver}.
 *
 * <p>Example URLs:
 * <pre>{@code
 * jdbc:coordinatordb://127.0.0.1:24702/default
 * jdbc:coordinatordb:https://db.example.com/analytics?ssl=true
 * }</pre>
 */
public final class CoordinatorDriver implements Driver {

    private static final Logger LOGGER = Logger.getLogger("com.coordinatordb.jdbc");

    static {
        try {
            DriverManager.registerDriver(new CoordinatorDriver());
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    public CoordinatorDriver() {
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        CoordinatorConfig config = CoordinatorConfig.parse(url, info);
        return new CoordinatorConnection(config);
    }

    @Override
    public boolean acceptsURL(String url) {
        return CoordinatorConfig.acceptsUrl(url);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        return CoordinatorConfig.getPropertyInfo(url, info);
    }

    @Override
    public int getMajorVersion() {
        return CoordinatorVersion.MAJOR;
    }

    @Override
    public int getMinorVersion() {
        return CoordinatorVersion.MINOR;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return LOGGER;
    }
}
