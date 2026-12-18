# Contributing to CoordinatorDB JDBC Driver

Thank you for your interest in contributing to `coordinatordb-jdbc`!

## Design Principles

1. **Zero runtime dependencies** — rely solely on the JDK 11+ standard library (`java.sql`, `javax.sql`, `java.net.http`). Never add runtime dependencies to `pom.xml`.
2. **Java 11 bytecode compatibility** — `pom.xml` compiles with `--release 11 -Xlint:all -Werror`. Keep all code warning-free on JDK 11+.
3. **Verify against live CoordinatorDB** — every protocol, type, or metadata change must be backed by a unit test and a live test in `CoordinatorLiveIntegrationTest`.

## Local Development

```bash
# Run unit tests (and live integration tests if coordinator-db is present)
./mvnw test -Dcoordinatordb.binary=/path/to/coordinator-db

# Build JAR, sources JAR, and javadoc JAR
./mvnw clean package
```

## Pull Request Checklist

- [ ] `./mvnw clean package -Dcoordinatordb.binary=/path/to/coordinator-db` passes with zero warnings and zero test failures
- [ ] New behavior is covered by unit and/or live integration tests
- [ ] `README.md` and `CHANGELOG.md` are updated for user-facing changes
