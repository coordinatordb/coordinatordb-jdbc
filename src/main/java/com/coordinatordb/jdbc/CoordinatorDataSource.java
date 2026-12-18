package com.coordinatordb.jdbc;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;
import javax.sql.DataSource;

/**
 * Standard {@link DataSource} implementation for CoordinatorDB, suitable for standalone apps
 * and connection pools such as HikariCP.
 */
public final class CoordinatorDataSource implements DataSource {

    private static final Logger LOGGER = Logger.getLogger("com.coordinatordb.jdbc");

    private String url;
    private String user;
    private String password;
    private int loginTimeoutSeconds = 0;
    private PrintWriter logWriter;
    private final Properties properties = new Properties();

    public CoordinatorDataSource() {
    }

    public CoordinatorDataSource(String url) {
        this.url = url;
    }

    public CoordinatorDataSource(String url, Properties properties) {
        this.url = url;
        if (properties != null) {
            this.properties.putAll(properties);
        }
    }

    public String getUrl() {
        return url;
    }

    public void setUrl(String url) {
        this.url = url;
    }

    public String getUser() {
        return user;
    }

    public void setUser(String user) {
        this.user = user;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public void setProperty(String key, String value) {
        if (key != null) {
            if (value == null) {
                properties.remove(key);
            } else {
                properties.setProperty(key, value);
            }
        }
    }

    @Override
    public Connection getConnection() throws SQLException {
        return getConnection(user, password);
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        if (url == null || url.isBlank()) {
            throw CoordinatorExceptions.invalidArgument("DataSource URL must be set");
        }
        Properties merged = new Properties();
        merged.putAll(properties);
        if (username != null && !username.isEmpty()) {
            merged.setProperty("user", username);
        }
        if (password != null) {
            merged.setProperty("password", password);
        }
        if (loginTimeoutSeconds > 0 && !merged.containsKey("connectTimeout")) {
            merged.setProperty("connectTimeout", String.valueOf(loginTimeoutSeconds * 1000));
        }
        CoordinatorConfig config = CoordinatorConfig.parse(url, merged);
        return new CoordinatorConnection(config);
    }

    @Override
    public PrintWriter getLogWriter() {
        return logWriter;
    }

    @Override
    public void setLogWriter(PrintWriter out) {
        this.logWriter = out;
    }

    @Override
    public void setLoginTimeout(int seconds) throws SQLException {
        if (seconds < 0) {
            throw CoordinatorExceptions.invalidArgument("loginTimeout must be >= 0");
        }
        this.loginTimeoutSeconds = seconds;
    }

    @Override
    public int getLoginTimeout() {
        return loginTimeoutSeconds;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return LOGGER;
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
}
