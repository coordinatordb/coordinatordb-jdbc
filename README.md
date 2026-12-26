<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png">
    <img alt="CoordinatorDB" src="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png" width="442">
  </picture>
</p>

<h3 align="center">
  JDBC Driver for CoordinatorDB
</h3>

<p align="center">
  <a href="https://github.com/coordinatordb/coordinatordb-jdbc/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/coordinatordb/coordinatordb-jdbc/ci.yml?style=flat-square&label=build" alt="Build Status"></a>
  <a href="https://coordinatordb.com"><img src="https://img.shields.io/badge/docs-coordinatordb.com-0A66C2?style=flat-square" alt="Documentation"></a>
  <a href="https://github.com/coordinatordb/coordinatordb-jdbc/releases"><img src="https://img.shields.io/github/v/release/coordinatordb/coordinatordb-jdbc?style=flat-square&display_name=tag" alt="Latest Release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Elastic%202.0-0A66C2?style=flat-square" alt="Elastic License 2.0"></a>
</p>

Zero-dependency **JDBC 4.2 driver** for **CoordinatorDB** built directly on CoordinatorDB's [HTTP SQL API](https://coordinatordb.com/docs/server/http-api) and JDK 11+ `java.net.http.HttpClient`.

Connect **JetBrains DataGrip**, **DBeaver**, **Apache Spark**, **Tableau**, **Metabase**, **Flyway**, **Liquibase**, and any Java / Kotlin / Scala application to CoordinatorDB with a single lightweight JAR.

## Highlights

- **Zero runtime dependencies** — one self-contained JAR (~90 KB) with no shading conflicts; requires only Java 11+.
- **Full SQL IDE introspection** — implements `DatabaseMetaData` over `system.database_catalog`, `system.table_catalog`, `system.column_catalog`, `system.procedures`, and `system.sql_functions` for DataGrip and DBeaver.
- **O(1)-memory streaming results** — streams rows lazily over `tsv_with_column_names_and_types` with exact `NULL`, escape, `Decimal` scale, `DateTime64`, `UInt64`, and `NaN`/`Inf` handling.
- **Real ACID transactions & savepoints** — full JDBC `setAutoCommit(false)`, `commit()`, `rollback()`, `Savepoint`, and `READ ONLY` transactions backed by CoordinatorDB's stateful HTTP sessions and MVCC Snapshot Isolation (`TRANSACTION_REPEATABLE_READ`), ready for Spring `@Transactional`, Flyway, Liquibase, and DataGrip manual-tx mode.
- **Fast batch inserts** — automatically coalesces `PreparedStatement` `INSERT INTO ... VALUES (?, ...)` batches into multi-row inserts to avoid `TOO_MANY_PARTS` on `MergeColumns` tables.
- **Security built in** — supports HTTP Basic authentication with SQL RBAC (`CREATE USER`, `CREATE ROLE`, `GRANT`), HTTPS reverse proxies, custom PEM CA bundles (`sslCa`), and `readOnly=true` enforcement via HTTP `GET`.

---

## Download

Download the latest single JAR from [GitHub Releases](https://github.com/coordinatordb/coordinatordb-jdbc/releases/latest):

```bash
curl -fLO https://github.com/coordinatordb/coordinatordb-jdbc/releases/latest/download/coordinatordb-jdbc.jar
```

---

## Connect in JetBrains DataGrip / PhpStorm / IntelliJ

1. Download `coordinatordb-jdbc.jar` from [Releases](https://github.com/coordinatordb/coordinatordb-jdbc/releases/latest).
2. Open **File → Data Sources...** (`Cmd+;` on macOS / `Ctrl+Alt+Shift+S` on Windows/Linux) and switch to the **Drivers** tab.
3. Click **`+`** to add a new custom driver and name it **CoordinatorDB**.
4. Under **Driver Files**, click **`+` → Custom JARs...** and select `coordinatordb-jdbc.jar`.
5. In the **Class** dropdown, select:
   ```text
   com.coordinatordb.jdbc.CoordinatorDriver
   ```
6. Under **URL templates**, add:
   ```text
   jdbc:coordinatordb://{host::127.0.0.1}[:{port::24702}][/{database::default}]
   ```
7. Click **Apply**, switch to the **Data Sources** tab, click **`+` → CoordinatorDB**, enter your connection URL (e.g. `jdbc:coordinatordb://127.0.0.1:24702/default`), and click **Test Connection**.

## Connect in DBeaver

1. Open **Database → Driver Manager → New**.
2. Set **Driver Name** to `CoordinatorDB`, **Class Name** to `com.coordinatordb.jdbc.CoordinatorDriver`, **Default Port** to `24702`, and **URL Template** to:
   ```text
   jdbc:coordinatordb://{host}:{port}/{database}
   ```
3. Open the **Libraries** tab → **Add File** → select `coordinatordb-jdbc.jar` → **OK**.
4. Create a new connection using **CoordinatorDB** and test it.

---

## Java Usage

### DriverManager & PreparedStatement

```java
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;

String url = "jdbc:coordinatordb://127.0.0.1:24702/default";
try (Connection conn = DriverManager.getConnection(url, "analyst", "secret")) {
    try (Statement stmt = conn.createStatement()) {
        stmt.executeUpdate(
            "CREATE TABLE IF NOT EXISTS events (" +
            "  id UInt64, kind String, amount Decimal(12, 2)" +
            ") ORDER BY (kind, id)"
        );
    }

    // Coalesced multi-row batch insert
    try (PreparedStatement ps = conn.prepareStatement(
            "INSERT INTO events (id, kind, amount) VALUES (?, ?, ?)")) {
        for (long i = 1; i <= 1000; i++) {
            ps.setLong(1, i);
            ps.setString(2, "purchase");
            ps.setBigDecimal(3, new BigDecimal("19.99"));
            ps.addBatch();
        }
        ps.executeBatch();
    }

    try (PreparedStatement ps = conn.prepareStatement(
            "SELECT kind, count() AS rows, sum(amount) AS total FROM events WHERE kind = ? GROUP BY kind")) {
        ps.setString(1, "purchase");
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                System.out.printf("%s: %d rows, total=%s%n",
                    rs.getString("kind"), rs.getLong("rows"), rs.getBigDecimal("total"));
            }
        }
    }
}
```

### Health Check (`PingResult`)

Standard JDBC `conn.isValid(5)` returns a `boolean`. To inspect the server reply, round-trip latency, and responding endpoint (useful with multi-node failover), unwrap `CoordinatorConnection` and call `ping()`:

```java
import com.coordinatordb.jdbc.CoordinatorConnection;
import com.coordinatordb.jdbc.PingResult;

PingResult ping = conn.unwrap(CoordinatorConnection.class).ping();
System.out.printf("Connected to %s (%s in %dms)%n",
    ping.getEndpoint(), ping.getMessage(), ping.getLatencyMillis());
```

### DataSource (HikariCP / Spring Boot)

```java
import com.coordinatordb.jdbc.CoordinatorDataSource;

CoordinatorDataSource ds = new CoordinatorDataSource("jdbc:coordinatordb://127.0.0.1:24702/analytics");
ds.setUser("analyst");
ds.setPassword("secret");
```

### ACID Transactions & Savepoints

```java
conn.setAutoCommit(false); // Opens a stateful HTTP session and executes BEGIN
try (Statement stmt = conn.createStatement()) {
    stmt.executeUpdate("INSERT INTO events VALUES (1, 'purchase', 19.99)");
    Savepoint sp = conn.setSavepoint("optional_step");
    stmt.executeUpdate("INSERT INTO events VALUES (2, 'discarded', 9.99)");
    conn.rollback(sp);
    conn.releaseSavepoint(sp);
    conn.commit();
} catch (SQLException e) {
    conn.rollback();
    throw e;
} finally {
    conn.setAutoCommit(true); // Closes the server HTTP session cleanly
}
```

> **Strict JDBC 4.2 semantics:** `commit()`, `rollback()`, and `setSavepoint()` throw `SQLException` (`25000`) when `autoCommit == true`. `setTransactionIsolation` enforces CoordinatorDB's MVCC Snapshot Isolation (`TRANSACTION_REPEATABLE_READ`) and rejects `TRANSACTION_SERIALIZABLE` / `TRANSACTION_NONE` with `SQLFeatureNotSupportedException`. Connecting to an older server without HTTP session support causes `setAutoCommit(false)` to throw `SQLFeatureNotSupportedException` instead of silently simulating transactions.

---

## JDBC URL & Connection Properties

```text
jdbc:coordinatordb://[user[:password]@]host[:port][/database][?key=value&...]
jdbc:coordinatordb:http://host[:port][/database][?key=value&...]
jdbc:coordinatordb:https://host[:port][/database][?key=value&...]
```

| Property | Alias | Default | Description |
| --- | --- | --- | --- |
| `user` | `username` | *(empty)* | Username for HTTP Basic authentication (SQL RBAC user). |
| `password` | — | *(empty)* | Password for HTTP Basic authentication. |
| `database` | `db` | `default` | Target database (overrides URL path segment). |
| `ssl` | `tls` | `false` (`true` for `https://`) | Enable HTTPS (default port `443` when omitted; HTTP defaults to `24702`). |
| `sslCa` | `tls_ca` | *(system roots)* | Path to a PEM CA certificate bundle for custom/self-signed HTTPS proxies. |
| `sslVerify` | `ssl_verify` | `true` | Verify TLS server certificates (set `false` only for local dev proxies). |
| `connectTimeout` | `connect_timeout` | `10000` | HTTP connection timeout in milliseconds. |
| `socketTimeout` | `queryTimeout` | `0` | Per-query read timeout in milliseconds (`0` = unlimited). |
| `sessionTimeout` | `session_timeout` | `60` | Idle timeout in seconds for transactional HTTP sessions opened by `setAutoCommit(false)`. |
| `readOnly` | `read_only` | `false` | Send queries over HTTP `GET` (and `BEGIN READ ONLY` in transactions) so CoordinatorDB enforces read-only execution (`403 READ_ONLY` on writes). |
| `pathPrefix` | `path_prefix` | *(empty)* | Optional URL path prefix when CoordinatorDB is behind an HTTPS reverse proxy (e.g. `/coordinatordb`). |
| `clientName` | `client_name` | `coordinatordb-jdbc/<version>` | Custom `User-Agent` header recorded in `system.client_connections`. |

> **Note:** CoordinatorDB's built-in HTTP listener binds to loopback (`127.0.0.1:24702`) by default. For remote production access over HTTPS, place nginx or Caddy in front of it — see the [Reverse Proxy Guide](https://coordinatordb.com/docs/server/reverse-proxy).

---

## Type Mapping

| CoordinatorDB Type | JDBC `java.sql.Types` | Default Java Type (`getObject`) |
| --- | --- | --- |
| `Bool` | `BOOLEAN` | `Boolean` |
| `Int8` / `Int16` / `Int32` / `Int64` | `TINYINT` / `SMALLINT` / `INTEGER` / `BIGINT` | `Byte` / `Short` / `Integer` / `Long` |
| `UInt8` / `UInt16` / `UInt32` | `SMALLINT` / `INTEGER` / `BIGINT` | `Short` / `Integer` / `Long` |
| `UInt64`, `Int128`–`UInt256` | `NUMERIC` | `BigInteger` |
| `Float16`, `BFloat16`, `Float32` | `FLOAT` | `Float` |
| `Float64` | `DOUBLE` | `Double` |
| `Decimal(P, S)` | `DECIMAL` | `BigDecimal` (preserves scale `S`) |
| `String` / `FixedString(N)` | `VARCHAR` / `CHAR` | `String` |
| `Date` / `Date32` | `DATE` | `java.sql.Date` (`LocalDate` via `getObject(i, LocalDate.class)`) |
| `Time` / `Time64(P)` | `TIME` | `java.sql.Time` (`LocalTime` via `getObject(i, LocalTime.class)`) |
| `DateTime` / `DateTime64(P)` | `TIMESTAMP` (`TIMESTAMP_WITH_TIMEZONE` with tz) | `java.sql.Timestamp` (`LocalDateTime` / `Instant` / `OffsetDateTime` supported) |
| `UUID` | `OTHER` | `java.util.UUID` |
| `IPv4`, `IPv6`, `Enum8`, `Enum16` | `VARCHAR` | `String` |
| `Array(T)` | `ARRAY` | `String` |
| `Map`, `Tuple`, `JSON`, `Variant`, `Dynamic`, `QBit`, `Bitmap`, `Geometry` | `OTHER` | `String` |

---

## Development & Building from Source

Requires Java 11 or newer (Maven Wrapper `./mvnw` is included):

```bash
# Run unit tests (and live integration tests if coordinatordb is available)
./mvnw test

# Run integration tests against a specific coordinatordb binary
./mvnw test -Dcoordinatordb.binary=/path/to/coordinatordb

# Run integration tests against an already running CoordinatorDB HTTP server
./mvnw test -Dcoordinatordb.http.url=http://127.0.0.1:24702

# Package the zero-dependency JAR, sources JAR, and javadoc JAR
./mvnw clean package
```

Built JARs are written to `target/coordinatordb-jdbc-<version>.jar`.

---

## Links & License

- **Database Repository**: [github.com/coordinatordb/coordinatordb](https://github.com/coordinatordb/coordinatordb)
- **Documentation**: [coordinatordb.com/docs](https://coordinatordb.com/docs/overview)
- **HTTP SQL API**: [coordinatordb.com/docs/server/http-api](https://coordinatordb.com/docs/server/http-api)
- **Go Client**: [github.com/coordinatordb/coordinatordb-go](https://github.com/coordinatordb/coordinatordb-go)
- **JavaScript / TypeScript Client**: [github.com/coordinatordb/coordinatordb-js](https://github.com/coordinatordb/coordinatordb-js)
- **Rust Client**: [github.com/coordinatordb/coordinatordb-rs](https://github.com/coordinatordb/coordinatordb-rs)
- **Helm Charts**: [github.com/coordinatordb/coordinatordb-helm](https://github.com/coordinatordb/coordinatordb-helm)
- **Homebrew Tap**: [github.com/coordinatordb/homebrew-tap](https://github.com/coordinatordb/homebrew-tap)
- **Agent Skills**: [github.com/coordinatordb/agent-skills](https://github.com/coordinatordb/agent-skills)
- **License**: [Elastic License 2.0 (ELv2)](LICENSE)
