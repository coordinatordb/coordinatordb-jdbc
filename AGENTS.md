# AGENTS.md

Guidelines for maintaining `coordinatordb/coordinatordb-jdbc`.

## Architecture Rules

- **Zero runtime dependencies**: the driver must only use JDK 11+ standard modules (`java.sql`, `java.net.http`, `java.logging`, `java.base`). JUnit 5 is `test`-scoped only.
- **Compiler strictness**: `pom.xml` compiles with `--release 11 -Xlint:all -Werror`. All builds must stay warning-free.
- **Locale safety**: always pass `Locale.ROOT` for case folding and numeric formatting.
- **CoordinatorDB system tables**: metadata queries target `system.database_catalog`, `system.table_catalog`, `system.column_catalog`, `system.procedures`, and `system.sql_functions`. Never assume ClickHouse table names (`system.databases`, `system.tables`, `system.columns`).
- **License**: Elastic License 2.0 (`Elastic-2.0`), matching `coordinatordb/coordinatordb`.

## Verification

Before committing or opening a PR:

```bash
./mvnw clean package -Dcoordinatordb.binary=/path/to/coordinator-db
```
