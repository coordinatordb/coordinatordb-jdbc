package com.coordinatordb.jdbc;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Base64;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link PingResult}, {@link CoordinatorConnection#ping()},
 * {@link CoordinatorConnection#ping(int)}, cluster failover, and {@link Connection#isValid(int)}.
 */
class PingResultTest {

    @Test
    void valueObjectEqualityHashCodeAndToString() {
        Duration latency = Duration.ofNanos(12_345_678L);
        PingResult a = new PingResult(true, "Ok.", latency, "http://127.0.0.1:24702");
        PingResult b = new PingResult(true, "Ok.", Duration.ofNanos(12_345_678L), "http://127.0.0.1:24702");
        PingResult c = new PingResult(true, "Ok.", Duration.ofMillis(50), "https://node2:443/prefix");

        assertTrue(a.isOk());
        assertEquals("Ok.", a.getMessage());
        assertEquals(latency, a.getLatency());
        assertEquals(12L, a.getLatencyMillis());
        assertEquals("http://127.0.0.1:24702", a.getEndpoint());

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, c);
        assertNotEquals(a, null);
        assertNotEquals(a, "Ok.");

        String text = a.toString();
        assertTrue(text.contains("ok=true"));
        assertTrue(text.contains("Ok."));
        assertTrue(text.contains("http://127.0.0.1:24702"));

        assertThrows(NullPointerException.class, () -> new PingResult(true, null, latency, "http://127.0.0.1:24702"));
        assertThrows(NullPointerException.class, () -> new PingResult(true, "Ok.", null, "http://127.0.0.1:24702"));
        assertThrows(NullPointerException.class, () -> new PingResult(true, "Ok.", latency, null));
    }

    @Test
    void pingReturnsTrimmedBodyLatencyAndEndpoint() throws Exception {
        AtomicReference<String> receivedPath = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ping", exchange -> {
            receivedPath.set(exchange.getRequestURI().getPath());
            byte[] body = "Ok.\n".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            try (Connection conn = DriverManager.getConnection("jdbc:coordinatordb://127.0.0.1:" + port + "/default")) {
                assertTrue(conn.isWrapperFor(CoordinatorConnection.class));
                PingResult res = conn.unwrap(CoordinatorConnection.class).ping();
                assertTrue(res.isOk());
                assertEquals("Ok.", res.getMessage());
                assertNotNull(res.getLatency());
                assertFalse(res.getLatency().isNegative());
                assertTrue(res.getLatencyMillis() >= 0L);
                assertEquals("http://127.0.0.1:" + port, res.getEndpoint());
                assertEquals("/ping", receivedPath.get());

                assertTrue(conn.isValid(5));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void pingDefaultsEmptyOrWhitespaceBodyToOk() throws Exception {
        AtomicInteger callCount = new AtomicInteger(0);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ping", exchange -> {
            int n = callCount.incrementAndGet();
            byte[] body = (n == 1 ? "" : "   \r\n  ").getBytes(StandardCharsets.UTF_8);
            if (body.length == 0) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
            } else {
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
            }
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            try (Connection conn = DriverManager.getConnection("jdbc:coordinatordb://127.0.0.1:" + port + "/default")) {
                CoordinatorConnection cdbConn = conn.unwrap(CoordinatorConnection.class);

                PingResult emptyRes = cdbConn.ping();
                assertTrue(emptyRes.isOk());
                assertEquals("Ok.", emptyRes.getMessage());
                assertEquals("http://127.0.0.1:" + port, emptyRes.getEndpoint());

                PingResult wsRes = cdbConn.ping(5);
                assertTrue(wsRes.isOk());
                assertEquals("Ok.", wsRes.getMessage());
                assertEquals("http://127.0.0.1:" + port, wsRes.getEndpoint());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void pingIncludesPathPrefixInEndpointAndRequestUri() throws Exception {
        AtomicReference<String> receivedPath = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/prefix/ping", exchange -> {
            receivedPath.set(exchange.getRequestURI().getPath());
            byte[] body = "  Ok.  \n".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            String url = "jdbc:coordinatordb://127.0.0.1:" + port + "/default?pathPrefix=/prefix/";
            try (Connection conn = DriverManager.getConnection(url)) {
                PingResult res = conn.unwrap(CoordinatorConnection.class).ping();
                assertTrue(res.isOk());
                assertEquals("Ok.", res.getMessage());
                assertEquals("/prefix/ping", receivedPath.get());
                assertEquals("http://127.0.0.1:" + port + "/prefix", res.getEndpoint());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void pingUsesAuthenticatedRootEndpointWhenCredentialsConfigured() throws Exception {
        String expectedAuth = "Basic " + Base64.getEncoder().encodeToString("alice:secret".getBytes(StandardCharsets.UTF_8));
        AtomicReference<String> receivedPath = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            receivedPath.set(exchange.getRequestURI().getPath());
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            if (expectedAuth.equals(auth)) {
                byte[] body = "Ok.\n".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
            } else {
                byte[] body = "CoordinatorDB::Exception [code=5008 name=AUTHENTICATION_FAILED]: invalid credentials\n"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(401, body.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
            }
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            String url = "jdbc:coordinatordb://127.0.0.1:" + port + "/default";

            Properties good = new Properties();
            good.setProperty("user", "alice");
            good.setProperty("password", "secret");
            try (Connection conn = DriverManager.getConnection(url, good)) {
                PingResult res = conn.unwrap(CoordinatorConnection.class).ping(5);
                assertTrue(res.isOk());
                assertEquals("Ok.", res.getMessage());
                assertEquals("/", receivedPath.get());
                assertEquals("http://127.0.0.1:" + port, res.getEndpoint());
                assertTrue(conn.isValid(5));
            }

            Properties bad = new Properties();
            bad.setProperty("user", "alice");
            bad.setProperty("password", "wrong");
            try (Connection conn = DriverManager.getConnection(url, bad)) {
                SQLException ex = assertThrows(SQLException.class,
                        () -> conn.unwrap(CoordinatorConnection.class).ping(5));
                assertEquals("28000", ex.getSQLState());
                assertFalse(conn.isValid(5));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void pingFailsOverAcrossClusterEndpointsAndRecordsRespondingEndpoint() throws Exception {
        AtomicInteger unhealthyHits = new AtomicInteger(0);
        AtomicInteger healthyHits = new AtomicInteger(0);

        HttpServer unhealthy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        unhealthy.createContext("/ping", exchange -> {
            unhealthyHits.incrementAndGet();
            byte[] body = "Service Unavailable\n".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(503, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        unhealthy.start();

        HttpServer healthy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        healthy.createContext("/ping", exchange -> {
            healthyHits.incrementAndGet();
            byte[] body = "Ok.\n".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        healthy.start();

        try {
            int deadPort = unusedPort();
            int unhealthyPort = unhealthy.getAddress().getPort();
            int healthyPort = healthy.getAddress().getPort();
            String url = "jdbc:coordinatordb://127.0.0.1:" + deadPort
                    + ",127.0.0.1:" + unhealthyPort
                    + ",127.0.0.1:" + healthyPort
                    + "/default?connectTimeout=1000";

            try (Connection conn = DriverManager.getConnection(url)) {
                CoordinatorConnection cdbConn = conn.unwrap(CoordinatorConnection.class);

                PingResult first = cdbConn.ping(5);
                assertTrue(first.isOk());
                assertEquals("Ok.", first.getMessage());
                assertTrue(first.getLatencyMillis() >= 0L);
                assertEquals("http://127.0.0.1:" + healthyPort, first.getEndpoint());
                assertEquals(1, unhealthyHits.get());
                assertEquals(1, healthyHits.get());

                // Subsequent ping sticks to the promoted healthy endpoint.
                PingResult second = cdbConn.ping(5);
                assertTrue(second.isOk());
                assertEquals("http://127.0.0.1:" + healthyPort, second.getEndpoint());
                assertEquals(1, unhealthyHits.get());
                assertEquals(2, healthyHits.get());

                assertTrue(conn.isValid(5));
            }
        } finally {
            unhealthy.stop(0);
            healthy.stop(0);
        }
    }

    @Test
    void pingThrowsAndIsValidReturnsFalseWhenUnreachableClosedOrInvalidTimeout() throws Exception {
        int deadPort = unusedPort();
        String url = "jdbc:coordinatordb://127.0.0.1:" + deadPort + "/default?connectTimeout=1000";

        CoordinatorConnection closedConn;
        try (Connection conn = DriverManager.getConnection(url)) {
            CoordinatorConnection cdbConn = conn.unwrap(CoordinatorConnection.class);
            closedConn = cdbConn;

            SQLException negPing = assertThrows(SQLException.class, () -> cdbConn.ping(-1));
            assertEquals("22023", negPing.getSQLState());

            SQLException negValid = assertThrows(SQLException.class, () -> conn.isValid(-1));
            assertEquals("22023", negValid.getSQLState());

            SQLException unreachable = assertThrows(SQLException.class, () -> cdbConn.ping(2));
            assertEquals("08001", unreachable.getSQLState());

            assertFalse(conn.isValid(2));
        }

        SQLException closedPing = assertThrows(SQLException.class, closedConn::ping);
        assertEquals("08003", closedPing.getSQLState());

        SQLException closedPingTimeout = assertThrows(SQLException.class, () -> closedConn.ping(5));
        assertEquals("08003", closedPingTimeout.getSQLState());

        assertFalse(closedConn.isValid(5));
    }

    private static int unusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
