# Changelog

All notable changes to `coordinatordb-jdbc` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-18

### Added

- Zero-dependency JDBC 4.2 driver (`com.coordinatordb.jdbc.CoordinatorDriver`) targeting JDK 11+ over CoordinatorDB's HTTP SQL API (`java.net.http.HttpClient`).
- `CoordinatorDataSource` (`javax.sql.DataSource`) for standalone applications and connection pools.
- Streaming `ResultSet` over `tsv_with_column_names_and_types` with exact escape handling, `NULL` decoding, `Decimal(P, S)` scale preservation, `DateTime64` timezone support, unsigned 64-bit / 128-bit / 256-bit integers, and `NaN`/`Inf`/`-Inf` float parsing.
- `PreparedStatement` with safe SQL literal binding, `ParameterMetaData`, and automatic multi-row `INSERT INTO ... VALUES (...), (...)` batch coalescing (chunked at 5,000 rows per HTTP request).
- Full `DatabaseMetaData` introspection over `system.database_catalog`, `system.table_catalog`, `system.column_catalog`, `system.procedures`, and `system.sql_functions` for JetBrains DataGrip and DBeaver.
- Support for HTTP Basic authentication (`users.xml`), HTTPS reverse proxies (`ssl=true`, custom PEM `sslCa`, `pathPrefix`), `USE <database>` schema switching, `readOnly=true` via HTTP `GET`, and `Statement.cancel()`.
- Automated GitHub Actions CI across JDK 11, 17, and 21 against a live `coordinator-db` binary, plus release workflow publishing versioned and latest JARs with SHA-256 checksums.
