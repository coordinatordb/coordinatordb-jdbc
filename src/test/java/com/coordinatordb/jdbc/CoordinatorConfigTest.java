package com.coordinatordb.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class CoordinatorConfigTest {

    @Test
    void acceptsValidUrlPrefixes() {
        assertTrue(CoordinatorConfig.acceptsUrl("jdbc:coordinatordb://127.0.0.1:24702/default"));
        assertTrue(CoordinatorConfig.acceptsUrl("jdbc:coordinatordb:http://localhost/analytics"));
        assertTrue(CoordinatorConfig.acceptsUrl("jdbc:coordinatordb:https://db.example.com/analytics"));
        assertTrue(CoordinatorConfig.acceptsUrl("JDBC:COORDINATORDB://localhost"));
        assertFalse(CoordinatorConfig.acceptsUrl("jdbc:postgresql://localhost:5432/db"));
        assertFalse(CoordinatorConfig.acceptsUrl(null));
    }

    @Test
    void parsesDefaultsAndMinimalUrl() throws SQLException {
        CoordinatorConfig cfg = CoordinatorConfig.parse("jdbc:coordinatordb://127.0.0.1", null);
        assertEquals("http", cfg.getScheme());
        assertEquals("127.0.0.1", cfg.getHost());
        assertEquals(24702, cfg.getPort());
        assertEquals("default", cfg.getDatabase());
        assertEquals("", cfg.getUser());
        assertEquals("", cfg.getPassword());
        assertFalse(cfg.isSsl());
        assertTrue(cfg.isSslVerify());
        assertFalse(cfg.isReadOnly());
        assertFalse(cfg.hasCredentials());
        assertEquals("", cfg.getPathPrefix());
    }

    @Test
    void parsesHttpsSchemeAndDefaultPort() throws SQLException {
        CoordinatorConfig cfg = CoordinatorConfig.parse("jdbc:coordinatordb:https://db.example.com/analytics", null);
        assertEquals("https", cfg.getScheme());
        assertTrue(cfg.isSsl());
        assertEquals("db.example.com", cfg.getHost());
        assertEquals(443, cfg.getPort());
        assertEquals("analytics", cfg.getDatabase());
        assertEquals("https://db.example.com:443/ping", cfg.pingUri().toString());
    }

    @Test
    void parsesUserInfoQueryParamsAndPropertiesPrecedence() throws SQLException {
        Properties props = new Properties();
        props.setProperty("password", "override_pw");
        props.setProperty("connectTimeout", "2500");

        CoordinatorConfig cfg = CoordinatorConfig.parse(
                "jdbc:coordinatordb://alice%40corp:url_pw@db.internal:8443/prod_db"
                        + "?ssl=true&sslVerify=false&readOnly=true&pathPrefix=/cdb/&socketTimeout=30000",
                props
        );

        assertEquals("https", cfg.getScheme());
        assertEquals("db.internal", cfg.getHost());
        assertEquals(8443, cfg.getPort());
        assertEquals("prod_db", cfg.getDatabase());
        assertEquals("alice@corp", cfg.getUser());
        assertEquals("override_pw", cfg.getPassword());
        assertTrue(cfg.hasCredentials());
        assertTrue(cfg.isSsl());
        assertFalse(cfg.isSslVerify());
        assertTrue(cfg.isReadOnly());
        assertEquals("/cdb", cfg.getPathPrefix());
        assertEquals(2500, cfg.getConnectTimeoutMillis());
        assertEquals(30000, cfg.getSocketTimeoutMillis());
        assertEquals("https://db.internal:8443/cdb/ping", cfg.pingUri().toString());
        assertEquals("jdbc:coordinatordb:https://db.internal:8443/prod_db", cfg.getJdbcUrlWithoutCredentials(null));
        assertFalse(cfg.getJdbcUrlWithoutCredentials(null).contains("override_pw"));
    }

    @Test
    void parsesIpv6Host() throws SQLException {
        CoordinatorConfig cfg = CoordinatorConfig.parse("jdbc:coordinatordb://[::1]:24702/default", null);
        assertEquals("[::1]", cfg.getHost());
        assertEquals("http://[::1]:24702/ping", cfg.pingUri().toString());
    }

    @Test
    void rejectsMalformedOrInvalidConfig() {
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost:99999/db", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost/a/b", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost?ssl=maybe", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost?connectTimeout=-1", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost?sessionTimeout=0", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost?sessionTimeout=-5", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost?unknown_param=1", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost?ssl_cert=/tmp/c.pem", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost?ssl_key=/tmp/k.pem", null));
        assertThrows(SQLException.class, () -> CoordinatorConfig.parse("jdbc:coordinatordb://localhost?ssl=false&ssl_cert=/tmp/c.pem&ssl_key=/tmp/k.pem", null));
    }

    @Test
    void parsesPlusHttpsDurationsMtlsAndCustomHeaders() throws SQLException {
        assertTrue(CoordinatorConfig.acceptsUrl("jdbc:coordinatordb+http://localhost:24702/default"));
        assertTrue(CoordinatorConfig.acceptsUrl("jdbc:coordinatordb+https://db.example.com/analytics"));

        CoordinatorConfig cfg = CoordinatorConfig.parse(
                "jdbc:coordinatordb+https://db.example.com/analytics"
                        + "?connect_timeout=1.5s&query_timeout=1m30s&session_timeout=2m"
                        + "&ssl_cert=/etc/cdb/client.pem&ssl_key=/etc/cdb/client.key"
                        + "&header.X-Tenant=acme",
                null
        );
        assertEquals("https", cfg.getScheme());
        assertTrue(cfg.isSsl());
        assertEquals(443, cfg.getPort());
        assertEquals(1500, cfg.getConnectTimeoutMillis());
        assertEquals(90_000, cfg.getSocketTimeoutMillis());
        assertEquals(120, cfg.getSessionTimeoutSeconds());
        assertEquals("/etc/cdb/client.pem", cfg.getSslCert());
        assertEquals("/etc/cdb/client.key", cfg.getSslKey());
        assertEquals("acme", cfg.getHeaders().get("X-Tenant"));
    }

    @Test
    void parsesSessionTimeoutAndBuildsSessionUris() throws SQLException {
        CoordinatorConfig defaults = CoordinatorConfig.parse("jdbc:coordinatordb://localhost/default", null);
        assertEquals(60, defaults.getSessionTimeoutSeconds());

        CoordinatorConfig custom = CoordinatorConfig.parse(
                "jdbc:coordinatordb://localhost:24702/analytics?sessionTimeout=120", null);
        assertEquals(120, custom.getSessionTimeoutSeconds());
        assertEquals(
                "http://localhost:24702/?database=analytics&session_id=sid-1&session_timeout=120&session_check=1",
                custom.queryUri("analytics", null, null, "sid-1", 120, true).toString()
        );
        assertEquals(
                "http://localhost:24702/?session_id=sid-1&session_close=1",
                custom.closeSessionUri("sid-1").toString()
        );
    }

    @Test
    void returnsDriverPropertyInfo() {
        DriverPropertyInfo[] props = CoordinatorConfig.getPropertyInfo("jdbc:coordinatordb://localhost:24702/analytics", null);
        assertTrue(props.length >= 8);
        boolean foundDb = false;
        for (DriverPropertyInfo p : props) {
            if ("database".equals(p.name)) {
                assertEquals("analytics", p.value);
                foundDb = true;
            }
        }
        assertTrue(foundDb);
    }
}
