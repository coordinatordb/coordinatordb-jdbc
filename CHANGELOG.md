# Changelog

## [0.1.0] - 2026-12-18

### Added

- Real server-backed ACID session transactions and savepoints over CoordinatorDB's stateful HTTP sessions (`session_id`, `session_timeout`, `session_check`, `session_close`):
  - `Connection.setAutoCommit(false/true)` with automatic `BEGIN` / `BEGIN READ ONLY`, lazy subsequent transactions, and immediate server session teardown on `setAutoCommit(true)` and `close()`
  - `Connection.commit()` and `Connection.rollback()` synchronized with server state via `X-CoordinatorDB-In-Transaction`
  - `Connection.setSavepoint()`, `setSavepoint(String)`, `rollback(Savepoint)`, and `releaseSavepoint(Savepoint)`
  - `sessionTimeout` (`session_timeout`) connection property (default `60` seconds)
  - Updated `DatabaseMetaData` transaction capabilities (`supportsTransactions()`, `supportsMultipleTransactions()`, `supportsSavepoints()`, `supportsDataDefinitionAndDataManipulationTransactions()`, `TRANSACTION_REPEATABLE_READ`)
- Strict JDBC 4.2 transaction contract enforcement:
  - `commit()`, `rollback()`, and `setSavepoint()` throw `SQLException` (`25000`) when `autoCommit == true`
  - `setTransactionIsolation()` enforces MVCC Snapshot Isolation (`TRANSACTION_REPEATABLE_READ`) and rejects `TRANSACTION_SERIALIZABLE` and `TRANSACTION_NONE` with `SQLFeatureNotSupportedException`
  - `setAutoCommit(false)` fails fast with `SQLFeatureNotSupportedException` (`0A000`) against older servers that do not support HTTP sessions instead of simulating transactions
- Zero-dependency JDBC 4.2 driver (`com.coordinatordb.jdbc.CoordinatorDriver`) targeting JDK 11+ over CoordinatorDB's HTTP SQL API (`java.net.http.HttpClient`).
- `CoordinatorDataSource` (`javax.sql.DataSource`) for standalone applications and connection pools.
- Streaming `ResultSet` over `tsv_with_column_names_and_types` with exact escape handling, `NULL` decoding, `Decimal(P, S)` scale preservation, `DateTime64` timezone support, unsigned 64-bit / 128-bit / 256-bit integers, and `NaN`/`Inf`/`-Inf` float parsing.
- `PreparedStatement` with safe SQL literal binding, `ParameterMetaData`, and automatic multi-row `INSERT INTO ... VALUES (...), (...)` batch coalescing (chunked at 5,000 rows per HTTP request).
- Full `DatabaseMetaData` introspection over `system.database_catalog`, `system.table_catalog`, `system.column_catalog`, `system.procedures`, and `system.sql_functions` for JetBrains DataGrip and DBeaver.
- Support for HTTP Basic authentication (`users.xml`), HTTPS reverse proxies (`ssl=true`, custom PEM `sslCa`, `pathPrefix`), `USE <database>` schema switching, `readOnly=true` via HTTP `GET`, and `Statement.cancel()`.
- Automated GitHub Actions CI across JDK 11, 17, and 21 against a live `coordinator-db` binary, plus release workflow publishing versioned and latest JARs with SHA-256 checksums.
