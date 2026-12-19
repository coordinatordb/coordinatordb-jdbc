package com.coordinatordb.jdbc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.RowIdLifetime;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * JDBC {@link DatabaseMetaData} backed by CoordinatorDB's {@code system.*} catalog tables
 * ({@code system.database_catalog}, {@code system.table_catalog}, {@code system.column_catalog},
 * {@code system.procedures}, {@code system.sql_functions}).
 *
 * <p>CoordinatorDB databases are exposed as JDBC schemas (clean 2-level {@code database.table}
 * hierarchy for DataGrip, DBeaver, Metabase, and Spark). Filters also fall back to {@code catalog}
 * when {@code schemaPattern} is omitted.
 */
final class CoordinatorDatabaseMetaData implements DatabaseMetaData {

    private static final String FALLBACK_PRODUCT_VERSION = "0.1.21";

    private static final String[] TABLE_TYPES = {
            "TABLE",
            "VIEW",
            "MATERIALIZED VIEW",
            "SYSTEM TABLE",
            "TEMPORARY TABLE"
    };

    private final CoordinatorConnection connection;
    private volatile String cachedProductVersion;

    CoordinatorDatabaseMetaData(CoordinatorConnection connection) {
        this.connection = connection;
    }

    private String resolveProductVersion() {
        String cached = cachedProductVersion;
        if (cached != null) {
            return cached;
        }
        String detected = FALLBACK_PRODUCT_VERSION;
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT version()")) {
            if (rs.next()) {
                String v = rs.getString(1);
                if (v != null && !v.isBlank()) {
                    detected = v.trim();
                }
            }
        } catch (SQLException ignored) {
            // Older CoordinatorDB versions (<= 0.1.21) do not expose version(); use fallback.
        }
        cachedProductVersion = detected;
        return detected;
    }

    @Override
    public String getDatabaseProductName() {
        return "CoordinatorDB";
    }

    @Override
    public String getDatabaseProductVersion() {
        return resolveProductVersion();
    }

    @Override
    public int getDatabaseMajorVersion() {
        return CoordinatorVersion.parseMajorMinor(resolveProductVersion())[0];
    }

    @Override
    public int getDatabaseMinorVersion() {
        return CoordinatorVersion.parseMajorMinor(resolveProductVersion())[1];
    }

    @Override
    public String getDriverName() {
        return CoordinatorVersion.DRIVER_NAME;
    }

    @Override
    public String getDriverVersion() {
        return CoordinatorVersion.VERSION;
    }

    @Override
    public int getDriverMajorVersion() {
        return CoordinatorVersion.MAJOR;
    }

    @Override
    public int getDriverMinorVersion() {
        return CoordinatorVersion.MINOR;
    }

    @Override
    public int getJDBCMajorVersion() {
        return 4;
    }

    @Override
    public int getJDBCMinorVersion() {
        return 2;
    }

    @Override
    public String getURL() {
        return connection.getConfig().getJdbcUrlWithoutCredentials(connection.getCurrentDatabase());
    }

    @Override
    public String getUserName() {
        String user = connection.getConfig().getUser();
        return user.isEmpty() ? "default" : user;
    }

    @Override
    public boolean isReadOnly() {
        return connection.isReadOnly();
    }

    @Override
    public Connection getConnection() {
        return connection;
    }

    @Override
    public ResultSet getCatalogs() {
        return CoordinatorResultSet.inMemory(
                null,
                new String[]{"TABLE_CAT"},
                new String[]{"String"},
                Collections.emptyList()
        );
    }

    @Override
    public ResultSet getSchemas() throws SQLException {
        return getSchemas(null, null);
    }

    @Override
    public ResultSet getSchemas(String catalog, String schemaPattern) throws SQLException {
        StringBuilder sql = new StringBuilder(
                "SELECT object_name FROM system.database_catalog"
        );
        if (schemaPattern != null && !schemaPattern.isEmpty() && !"%".equals(schemaPattern)) {
            sql.append(" WHERE object_name LIKE ").append(SqlUtils.quoteLikePattern(schemaPattern));
        }
        sql.append(" ORDER BY object_name");

        List<String[]> rows = new ArrayList<>();
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql.toString())) {
            while (rs.next()) {
                rows.add(new String[]{rs.getString(1), null});
            }
        }
        return CoordinatorResultSet.inMemory(
                null,
                new String[]{"TABLE_SCHEM", "TABLE_CATALOG"},
                new String[]{"String", "Nullable(String)"},
                rows
        );
    }

    @Override
    public ResultSet getTableTypes() {
        List<String[]> rows = new ArrayList<>(TABLE_TYPES.length);
        for (String type : TABLE_TYPES) {
            rows.add(new String[]{type});
        }
        return CoordinatorResultSet.inMemory(
                null,
                new String[]{"TABLE_TYPE"},
                new String[]{"String"},
                rows
        );
    }

    @Override
    public ResultSet getTables(String catalog, String schemaPattern, String tableNamePattern, String[] types)
            throws SQLException {
        String effectiveSchema = resolveSchemaFilter(catalog, schemaPattern);
        Set<String> allowedTypes = null;
        if (types != null && types.length > 0) {
            allowedTypes = new HashSet<>();
            for (String t : types) {
                if (t != null) {
                    allowedTypes.add(t.toUpperCase(Locale.ROOT));
                }
            }
        }

        StringBuilder sql = new StringBuilder(
                "SELECT database_name, object_name, engine_name, is_session_scoped, table_comment "
                        + "FROM system.table_catalog"
        );
        List<String> predicates = new ArrayList<>();
        if (effectiveSchema != null && !effectiveSchema.isEmpty() && !"%".equals(effectiveSchema)) {
            predicates.add("database_name LIKE " + SqlUtils.quoteLikePattern(effectiveSchema));
        }
        if (tableNamePattern != null && !tableNamePattern.isEmpty() && !"%".equals(tableNamePattern)) {
            predicates.add("object_name LIKE " + SqlUtils.quoteLikePattern(tableNamePattern));
        }
        if (!predicates.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", predicates));
        }
        sql.append(" ORDER BY database_name, object_name");

        List<String[]> rows = new ArrayList<>();
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql.toString())) {
            while (rs.next()) {
                String db = rs.getString(1);
                String table = rs.getString(2);
                String engine = rs.getString(3);
                boolean isTemp = rs.getInt(4) != 0;
                String comment = rs.getString(5);

                String tableType = classifyTableType(db, engine, isTemp);
                if (allowedTypes != null && !allowedTypes.contains(tableType)) {
                    continue;
                }
                rows.add(new String[]{
                        null,       // TABLE_CAT
                        db,         // TABLE_SCHEM
                        table,      // TABLE_NAME
                        tableType,  // TABLE_TYPE
                        comment,    // REMARKS
                        null,       // TYPE_CAT
                        null,       // TYPE_SCHEM
                        null,       // TYPE_NAME
                        null,       // SELF_REFERENCING_COL_NAME
                        null        // REF_GENERATION
                });
            }
        }

        return CoordinatorResultSet.inMemory(
                null,
                new String[]{
                        "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS",
                        "TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "SELF_REFERENCING_COL_NAME", "REF_GENERATION"
                },
                new String[]{
                        "Nullable(String)", "String", "String", "String", "Nullable(String)",
                        "Nullable(String)", "Nullable(String)", "Nullable(String)", "Nullable(String)", "Nullable(String)"
                },
                rows
        );
    }

    @Override
    public ResultSet getColumns(String catalog, String schemaPattern, String tableNamePattern, String columnNamePattern)
            throws SQLException {
        String effectiveSchema = resolveSchemaFilter(catalog, schemaPattern);

        StringBuilder sql = new StringBuilder(
                "SELECT database_name, table_name, column_name, data_type, ordinal, "
                        + "default_clause_kind, default_sql, column_comment, "
                        + "fixed_string_bytes, precision_digits, precision_base, decimal_scale, fractional_second_digits "
                        + "FROM system.column_catalog"
        );
        List<String> predicates = new ArrayList<>();
        if (effectiveSchema != null && !effectiveSchema.isEmpty() && !"%".equals(effectiveSchema)) {
            predicates.add("database_name LIKE " + SqlUtils.quoteLikePattern(effectiveSchema));
        }
        if (tableNamePattern != null && !tableNamePattern.isEmpty() && !"%".equals(tableNamePattern)) {
            predicates.add("table_name LIKE " + SqlUtils.quoteLikePattern(tableNamePattern));
        }
        if (columnNamePattern != null && !columnNamePattern.isEmpty() && !"%".equals(columnNamePattern)) {
            predicates.add("column_name LIKE " + SqlUtils.quoteLikePattern(columnNamePattern));
        }
        if (!predicates.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", predicates));
        }
        sql.append(" ORDER BY database_name, table_name, ordinal");

        List<String[]> rows = new ArrayList<>();
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql.toString())) {
            while (rs.next()) {
                String db = rs.getString(1);
                String table = rs.getString(2);
                String col = rs.getString(3);
                String rawType = rs.getString(4);
                int ordinal = rs.getInt(5);
                String defaultKind = rs.getString(6);
                String defaultSql = rs.getString(7);
                String comment = rs.getString(8);
                String fixedBytes = rs.getString(9);
                String precDigits = rs.getString(10);
                String precBase = rs.getString(11);
                String decScale = rs.getString(12);
                String dtScale = rs.getString(13);

                CoordinatorColumnType parsed = CoordinatorColumnType.parse(rawType);
                int colSize = parsed.getPrecision();
                if (fixedBytes != null) {
                    colSize = Integer.parseInt(fixedBytes);
                } else if (precDigits != null) {
                    colSize = Integer.parseInt(precDigits);
                }
                String decimalDigits = decScale != null ? decScale
                        : (dtScale != null ? dtScale : String.valueOf(parsed.getScale()));
                String radix = precBase != null ? precBase : "10";
                String columnDef = (defaultSql != null && !defaultSql.isEmpty()) ? defaultSql : null;
                boolean isGenerated = "REALIZED".equalsIgnoreCase(defaultKind) || "ALIAS".equalsIgnoreCase(defaultKind);

                rows.add(new String[]{
                        null,                                                               // 1. TABLE_CAT
                        db,                                                                 // 2. TABLE_SCHEM
                        table,                                                              // 3. TABLE_NAME
                        col,                                                                // 4. COLUMN_NAME
                        String.valueOf(parsed.getJdbcType()),                               // 5. DATA_TYPE
                        rawType,                                                            // 6. TYPE_NAME
                        String.valueOf(colSize),                                            // 7. COLUMN_SIZE
                        null,                                                               // 8. BUFFER_LENGTH
                        decimalDigits,                                                      // 9. DECIMAL_DIGITS
                        radix,                                                              // 10. NUM_PREC_RADIX
                        String.valueOf(parsed.isNullable() ? columnNullable : columnNoNulls), // 11. NULLABLE
                        comment,                                                            // 12. REMARKS
                        columnDef,                                                          // 13. COLUMN_DEF
                        null,                                                               // 14. SQL_DATA_TYPE
                        null,                                                               // 15. SQL_DATETIME_SUB
                        fixedBytes,                                                         // 16. CHAR_OCTET_LENGTH
                        String.valueOf(ordinal),                                            // 17. ORDINAL_POSITION
                        parsed.isNullable() ? "YES" : "NO",                                 // 18. IS_NULLABLE
                        null,                                                               // 19. SCOPE_CATALOG
                        null,                                                               // 20. SCOPE_SCHEMA
                        null,                                                               // 21. SCOPE_TABLE
                        null,                                                               // 22. SOURCE_DATA_TYPE
                        "NO",                                                               // 23. IS_AUTOINCREMENT
                        isGenerated ? "YES" : "NO"                                          // 24. IS_GENERATEDCOLUMN
                });
            }
        }

        return CoordinatorResultSet.inMemory(
                null,
                new String[]{
                        "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE",
                        "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS", "NUM_PREC_RADIX",
                        "NULLABLE", "REMARKS", "COLUMN_DEF", "SQL_DATA_TYPE", "SQL_DATETIME_SUB",
                        "CHAR_OCTET_LENGTH", "ORDINAL_POSITION", "IS_NULLABLE", "SCOPE_CATALOG",
                        "SCOPE_SCHEMA", "SCOPE_TABLE", "SOURCE_DATA_TYPE", "IS_AUTOINCREMENT", "IS_GENERATEDCOLUMN"
                },
                new String[]{
                        "Nullable(String)", "String", "String", "String", "Int32",
                        "String", "Int32", "Nullable(Int32)", "Nullable(Int32)", "Int32",
                        "Int32", "Nullable(String)", "Nullable(String)", "Nullable(Int32)", "Nullable(Int32)",
                        "Nullable(Int32)", "Int32", "String", "Nullable(String)",
                        "Nullable(String)", "Nullable(String)", "Nullable(Int16)", "String", "String"
                },
                rows
        );
    }

    @Override
    public ResultSet getPrimaryKeys(String catalog, String schema, String table) throws SQLException {
        String effectiveSchema = resolveSchemaFilter(catalog, schema);
        StringBuilder sql = new StringBuilder(
                "SELECT database_name, table_name, column_name "
                        + "FROM system.column_catalog WHERE used_in_primary_key = 1"
        );
        if (effectiveSchema != null && !effectiveSchema.isEmpty()) {
            sql.append(" AND database_name = ").append(SqlUtils.quoteSqlString(effectiveSchema));
        }
        if (table != null && !table.isEmpty()) {
            sql.append(" AND table_name = ").append(SqlUtils.quoteSqlString(table));
        }
        sql.append(" ORDER BY database_name, table_name, ordinal");

        List<String[]> rows = new ArrayList<>();
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql.toString())) {
            int seq = 0;
            String lastKey = "";
            while (rs.next()) {
                String db = rs.getString(1);
                String tbl = rs.getString(2);
                String col = rs.getString(3);
                String key = db + "." + tbl;
                if (!key.equals(lastKey)) {
                    seq = 0;
                    lastKey = key;
                }
                seq++;
                rows.add(new String[]{null, db, tbl, col, String.valueOf(seq), "PRIMARY"});
            }
        }
        return CoordinatorResultSet.inMemory(
                null,
                new String[]{"TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "KEY_SEQ", "PK_NAME"},
                new String[]{"Nullable(String)", "String", "String", "String", "Int16", "String"},
                rows
        );
    }

    @Override
    public ResultSet getProcedures(String catalog, String schemaPattern, String procedureNamePattern)
            throws SQLException {
        String effectiveSchema = resolveSchemaFilter(catalog, schemaPattern);
        StringBuilder sql = new StringBuilder(
                "SELECT database_name, procedure_name FROM system.procedures"
        );
        List<String> predicates = new ArrayList<>();
        if (effectiveSchema != null && !effectiveSchema.isEmpty() && !"%".equals(effectiveSchema)) {
            predicates.add("database_name LIKE " + SqlUtils.quoteLikePattern(effectiveSchema));
        }
        if (procedureNamePattern != null && !procedureNamePattern.isEmpty() && !"%".equals(procedureNamePattern)) {
            predicates.add("procedure_name LIKE " + SqlUtils.quoteLikePattern(procedureNamePattern));
        }
        if (!predicates.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", predicates));
        }
        sql.append(" ORDER BY database_name, procedure_name");

        List<String[]> rows = new ArrayList<>();
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql.toString())) {
            while (rs.next()) {
                String db = rs.getString(1);
                String name = rs.getString(2);
                rows.add(new String[]{
                        null, db, name, null, null, null, "", String.valueOf(procedureResultUnknown), name
                });
            }
        }
        return CoordinatorResultSet.inMemory(
                null,
                new String[]{
                        "PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME",
                        "RESERVED1", "RESERVED2", "RESERVED3", "REMARKS", "PROCEDURE_TYPE", "SPECIFIC_NAME"
                },
                new String[]{
                        "Nullable(String)", "String", "String",
                        "Nullable(String)", "Nullable(String)", "Nullable(String)", "String", "Int16", "String"
                },
                rows
        );
    }

    @Override
    public ResultSet getFunctions(String catalog, String schemaPattern, String functionNamePattern)
            throws SQLException {
        StringBuilder sql = new StringBuilder(
                "SELECT function_name, summary FROM system.sql_functions"
        );
        if (functionNamePattern != null && !functionNamePattern.isEmpty() && !"%".equals(functionNamePattern)) {
            sql.append(" WHERE function_name LIKE ").append(SqlUtils.quoteLikePattern(functionNamePattern));
        }
        sql.append(" ORDER BY function_name");

        List<String[]> rows = new ArrayList<>();
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql.toString())) {
            while (rs.next()) {
                String fn = rs.getString(1);
                String summary = rs.getString(2);
                rows.add(new String[]{
                        null, "system", fn, summary, String.valueOf(functionNoTable), fn
                });
            }
        }
        return CoordinatorResultSet.inMemory(
                null,
                new String[]{"FUNCTION_CAT", "FUNCTION_SCHEM", "FUNCTION_NAME", "REMARKS", "FUNCTION_TYPE", "SPECIFIC_NAME"},
                new String[]{"Nullable(String)", "String", "String", "Nullable(String)", "Int16", "String"},
                rows
        );
    }

    @Override
    public ResultSet getTypeInfo() {
        List<String[]> rows = Arrays.asList(
                typeRow("Bool", Types.BOOLEAN, 1, null, null, false, 0, 0),
                typeRow("Int8", Types.TINYINT, 3, null, null, false, 0, 0),
                typeRow("Int16", Types.SMALLINT, 5, null, null, false, 0, 0),
                typeRow("Int32", Types.INTEGER, 10, null, null, false, 0, 0),
                typeRow("Int64", Types.BIGINT, 19, null, null, false, 0, 0),
                typeRow("Int128", Types.NUMERIC, 39, null, null, false, 0, 0),
                typeRow("Int256", Types.NUMERIC, 77, null, null, false, 0, 0),
                typeRow("UInt8", Types.SMALLINT, 3, null, null, true, 0, 0),
                typeRow("UInt16", Types.INTEGER, 5, null, null, true, 0, 0),
                typeRow("UInt32", Types.BIGINT, 10, null, null, true, 0, 0),
                typeRow("UInt64", Types.NUMERIC, 20, null, null, true, 0, 0),
                typeRow("UInt128", Types.NUMERIC, 39, null, null, true, 0, 0),
                typeRow("UInt256", Types.NUMERIC, 78, null, null, true, 0, 0),
                typeRow("Float16", Types.FLOAT, 4, null, null, false, 0, 0),
                typeRow("BFloat16", Types.FLOAT, 3, null, null, false, 0, 0),
                typeRow("Float32", Types.FLOAT, 7, null, null, false, 0, 0),
                typeRow("Float64", Types.DOUBLE, 15, null, null, false, 0, 0),
                typeRow("Decimal", Types.DECIMAL, 38, null, null, false, 0, 38),
                typeRow("String", Types.VARCHAR, 65535, "'", "'", false, 0, 0),
                typeRow("FixedString", Types.CHAR, 65535, "'", "'", false, 0, 0),
                typeRow("Date", Types.DATE, 10, "'", "'", false, 0, 0),
                typeRow("Date32", Types.DATE, 10, "'", "'", false, 0, 0),
                typeRow("Time", Types.TIME, 8, "'", "'", false, 0, 0),
                typeRow("Time64", Types.TIME, 18, "'", "'", false, 0, 9),
                typeRow("DateTime", Types.TIMESTAMP, 19, "'", "'", false, 0, 0),
                typeRow("DateTime64", Types.TIMESTAMP, 29, "'", "'", false, 0, 9),
                typeRow("UUID", Types.OTHER, 36, "'", "'", false, 0, 0),
                typeRow("IPv4", Types.VARCHAR, 15, "'", "'", false, 0, 0),
                typeRow("IPv6", Types.VARCHAR, 39, "'", "'", false, 0, 0),
                typeRow("JSON", Types.OTHER, 65535, "'", "'", false, 0, 0),
                typeRow("Array", Types.ARRAY, 65535, null, null, false, 0, 0),
                typeRow("Map", Types.OTHER, 65535, null, null, false, 0, 0),
                typeRow("Tuple", Types.OTHER, 65535, null, null, false, 0, 0),
                typeRow("Bitmap", Types.OTHER, 65535, null, null, false, 0, 0),
                typeRow("QBit", Types.OTHER, 65535, null, null, false, 0, 0)
        );
        return CoordinatorResultSet.inMemory(
                null,
                new String[]{
                        "TYPE_NAME", "DATA_TYPE", "PRECISION", "LITERAL_PREFIX", "LITERAL_SUFFIX",
                        "CREATE_PARAMS", "NULLABLE", "CASE_SENSITIVE", "SEARCHABLE", "UNSIGNED_ATTRIBUTE",
                        "FIXED_PREC_SCALE", "AUTO_INCREMENT", "LOCAL_TYPE_NAME", "MINIMUM_SCALE",
                        "MAXIMUM_SCALE", "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "NUM_PREC_RADIX"
                },
                new String[]{
                        "String", "Int32", "Int32", "Nullable(String)", "Nullable(String)",
                        "Nullable(String)", "Int16", "Bool", "Int16", "Bool",
                        "Bool", "Bool", "String", "Int16",
                        "Int16", "Int32", "Int32", "Int32"
                },
                rows
        );
    }

    private static String[] typeRow(
            String name, int jdbcType, int precision, String prefix, String suffix,
            boolean unsigned, int minScale, int maxScale
    ) {
        return new String[]{
                name,
                String.valueOf(jdbcType),
                String.valueOf(precision),
                prefix,
                suffix,
                null,
                String.valueOf(typeNullable),
                "true",
                String.valueOf(typeSearchable),
                String.valueOf(unsigned),
                "false",
                "false",
                name,
                String.valueOf(minScale),
                String.valueOf(maxScale),
                "0",
                "0",
                "10"
        };
    }

    private static String classifyTableType(String database, String engine, boolean isTemp) {
        if (isTemp) {
            return "TEMPORARY TABLE";
        }
        if ("system".equals(database)) {
            return "SYSTEM TABLE";
        }
        if ("View".equalsIgnoreCase(engine)) {
            return "VIEW";
        }
        if ("MaterializedView".equalsIgnoreCase(engine)) {
            return "MATERIALIZED VIEW";
        }
        return "TABLE";
    }

    private static String resolveSchemaFilter(String catalog, String schemaPattern) {
        if (schemaPattern != null && !schemaPattern.isEmpty()) {
            return schemaPattern;
        }
        if (catalog != null && !catalog.isEmpty()) {
            return catalog;
        }
        return null;
    }

    // --- Empty-but-properly-typed metadata ResultSets for IDE introspection ---

    @Override
    public ResultSet getProcedureColumns(String catalog, String schemaPattern, String procedureNamePattern, String columnNamePattern) {
        return emptyMeta("PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME", "COLUMN_NAME", "COLUMN_TYPE",
                "DATA_TYPE", "TYPE_NAME", "PRECISION", "LENGTH", "SCALE", "RADIX", "NULLABLE", "REMARKS",
                "COLUMN_DEF", "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "CHAR_OCTET_LENGTH", "ORDINAL_POSITION",
                "IS_NULLABLE", "SPECIFIC_NAME");
    }

    @Override
    public ResultSet getFunctionColumns(String catalog, String schemaPattern, String functionNamePattern, String columnNamePattern) {
        return emptyMeta("FUNCTION_CAT", "FUNCTION_SCHEM", "FUNCTION_NAME", "COLUMN_NAME", "COLUMN_TYPE",
                "DATA_TYPE", "TYPE_NAME", "PRECISION", "LENGTH", "SCALE", "RADIX", "NULLABLE", "REMARKS",
                "CHAR_OCTET_LENGTH", "ORDINAL_POSITION", "IS_NULLABLE", "SPECIFIC_NAME");
    }

    @Override
    public ResultSet getColumnPrivileges(String catalog, String schema, String table, String columnNamePattern) {
        return emptyMeta("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "GRANTOR", "GRANTEE", "PRIVILEGE", "IS_GRANTABLE");
    }

    @Override
    public ResultSet getTablePrivileges(String catalog, String schemaPattern, String tableNamePattern) {
        return emptyMeta("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "GRANTOR", "GRANTEE", "PRIVILEGE", "IS_GRANTABLE");
    }

    @Override
    public ResultSet getBestRowIdentifier(String catalog, String schema, String table, int scope, boolean nullable) {
        return emptyMeta("SCOPE", "COLUMN_NAME", "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS", "PSEUDO_COLUMN");
    }

    @Override
    public ResultSet getVersionColumns(String catalog, String schema, String table) {
        return emptyMeta("SCOPE", "COLUMN_NAME", "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS", "PSEUDO_COLUMN");
    }

    @Override
    public ResultSet getImportedKeys(String catalog, String schema, String table) {
        return emptyKeyMeta();
    }

    @Override
    public ResultSet getExportedKeys(String catalog, String schema, String table) {
        return emptyKeyMeta();
    }

    @Override
    public ResultSet getCrossReference(String parentCatalog, String parentSchema, String parentTable,
                                       String foreignCatalog, String foreignSchema, String foreignTable) {
        return emptyKeyMeta();
    }

    private static ResultSet emptyKeyMeta() {
        return emptyMeta("PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME", "PKCOLUMN_NAME",
                "FKTABLE_CAT", "FKTABLE_SCHEM", "FKTABLE_NAME", "FKCOLUMN_NAME",
                "KEY_SEQ", "UPDATE_RULE", "DELETE_RULE", "FK_NAME", "PK_NAME", "DEFERRABILITY");
    }

    @Override
    public ResultSet getIndexInfo(String catalog, String schema, String table, boolean unique, boolean approximate) {
        return emptyMeta("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "NON_UNIQUE", "INDEX_QUALIFIER",
                "INDEX_NAME", "TYPE", "ORDINAL_POSITION", "COLUMN_NAME", "ASC_OR_DESC",
                "CARDINALITY", "PAGES", "FILTER_CONDITION");
    }

    @Override
    public ResultSet getUDTs(String catalog, String schemaPattern, String typeNamePattern, int[] types) {
        return emptyMeta("TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "CLASS_NAME", "DATA_TYPE", "REMARKS", "BASE_TYPE");
    }

    @Override
    public ResultSet getSuperTypes(String catalog, String schemaPattern, String typeNamePattern) {
        return emptyMeta("TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "SUPERTYPE_CAT", "SUPERTYPE_SCHEM", "SUPERTYPE_NAME");
    }

    @Override
    public ResultSet getSuperTables(String catalog, String schemaPattern, String tableNamePattern) {
        return emptyMeta("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "SUPERTABLE_NAME");
    }

    @Override
    public ResultSet getAttributes(String catalog, String schemaPattern, String typeNamePattern, String attributeNamePattern) {
        return emptyMeta("TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "ATTR_NAME", "DATA_TYPE", "ATTR_TYPE_NAME",
                "ATTR_SIZE", "DECIMAL_DIGITS", "NUM_PREC_RADIX", "NULLABLE", "REMARKS", "ATTR_DEF",
                "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "CHAR_OCTET_LENGTH", "ORDINAL_POSITION", "IS_NULLABLE",
                "SCOPE_CATALOG", "SCOPE_SCHEMA", "SCOPE_TABLE", "SOURCE_DATA_TYPE");
    }

    @Override
    public ResultSet getClientInfoProperties() {
        return emptyMeta("NAME", "MAX_LEN", "DEFAULT_VALUE", "DESCRIPTION");
    }

    @Override
    public ResultSet getPseudoColumns(String catalog, String schemaPattern, String tableNamePattern, String columnNamePattern) {
        return emptyMeta("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE",
                "COLUMN_SIZE", "DECIMAL_DIGITS", "NUM_PREC_RADIX", "COLUMN_USAGE", "REMARKS",
                "CHAR_OCTET_LENGTH", "IS_NULLABLE");
    }

    private static ResultSet emptyMeta(String... columns) {
        String[] types = new String[columns.length];
        Arrays.fill(types, "Nullable(String)");
        return CoordinatorResultSet.inMemory(null, columns, types, Collections.emptyList());
    }

    // --- SQL capabilities & identifier rules ---

    @Override public boolean allProceduresAreCallable() { return true; }
    @Override public boolean allTablesAreSelectable() { return true; }
    @Override public boolean nullsAreSortedHigh() { return true; }
    @Override public boolean nullsAreSortedLow() { return false; }
    @Override public boolean nullsAreSortedAtStart() { return false; }
    @Override public boolean nullsAreSortedAtEnd() { return true; }
    @Override public boolean usesLocalFiles() { return false; }
    @Override public boolean usesLocalFilePerTable() { return false; }
    @Override public boolean supportsMixedCaseIdentifiers() { return true; }
    @Override public boolean storesUpperCaseIdentifiers() { return false; }
    @Override public boolean storesLowerCaseIdentifiers() { return false; }
    @Override public boolean storesMixedCaseIdentifiers() { return true; }
    @Override public boolean supportsMixedCaseQuotedIdentifiers() { return true; }
    @Override public boolean storesUpperCaseQuotedIdentifiers() { return false; }
    @Override public boolean storesLowerCaseQuotedIdentifiers() { return false; }
    @Override public boolean storesMixedCaseQuotedIdentifiers() { return true; }
    @Override public String getIdentifierQuoteString() { return "`"; }
    @Override public String getSQLKeywords() {
        return "CHANGE,CODEC,ENGINE,FORMAT,MATERIALIZED,MERGECOLUMNS,PARTITION,PROJECTION,QUALIFY,REALIZED,SAMPLE,SETTINGS,TTL";
    }
    @Override public String getNumericFunctions() { return "abs,ceil,floor,round,sqrt,pow,exp,ln,log10,sin,cos,tan"; }
    @Override public String getStringFunctions() { return "concat,length,lower,upper,substring,trim,replace,split_by_char"; }
    @Override public String getSystemFunctions() { return "current_database"; }
    @Override public String getTimeDateFunctions() { return "now,today,to_date,to_datetime,to_datetime64,time_bucket,date_diff"; }
    @Override public String getSearchStringEscape() { return "\\"; }
    @Override public String getExtraNameCharacters() { return ""; }
    @Override public boolean supportsAlterTableWithAddColumn() { return true; }
    @Override public boolean supportsAlterTableWithDropColumn() { return true; }
    @Override public boolean supportsColumnAliasing() { return true; }
    @Override public boolean nullPlusNonNullIsNull() { return true; }
    @Override public boolean supportsConvert() { return false; }
    @Override public boolean supportsConvert(int fromType, int toType) { return false; }
    @Override public boolean supportsTableCorrelationNames() { return true; }
    @Override public boolean supportsDifferentTableCorrelationNames() { return false; }
    @Override public boolean supportsExpressionsInOrderBy() { return true; }
    @Override public boolean supportsOrderByUnrelated() { return true; }
    @Override public boolean supportsGroupBy() { return true; }
    @Override public boolean supportsGroupByUnrelated() { return true; }
    @Override public boolean supportsGroupByBeyondSelect() { return true; }
    @Override public boolean supportsLikeEscapeClause() { return true; }
    @Override public boolean supportsMultipleResultSets() { return false; }
    @Override public boolean supportsMultipleTransactions() { return true; }
    @Override public boolean supportsNonNullableColumns() { return true; }
    @Override public boolean supportsMinimumSQLGrammar() { return true; }
    @Override public boolean supportsCoreSQLGrammar() { return true; }
    @Override public boolean supportsExtendedSQLGrammar() { return false; }
    @Override public boolean supportsANSI92EntryLevelSQL() { return true; }
    @Override public boolean supportsANSI92IntermediateSQL() { return false; }
    @Override public boolean supportsANSI92FullSQL() { return false; }
    @Override public boolean supportsIntegrityEnhancementFacility() { return false; }
    @Override public boolean supportsOuterJoins() { return true; }
    @Override public boolean supportsFullOuterJoins() { return true; }
    @Override public boolean supportsLimitedOuterJoins() { return true; }
    @Override public String getSchemaTerm() { return "database"; }
    @Override public String getProcedureTerm() { return "procedure"; }
    @Override public String getCatalogTerm() { return "catalog"; }
    @Override public boolean isCatalogAtStart() { return true; }
    @Override public String getCatalogSeparator() { return "."; }
    @Override public boolean supportsSchemasInDataManipulation() { return true; }
    @Override public boolean supportsSchemasInProcedureCalls() { return true; }
    @Override public boolean supportsSchemasInTableDefinitions() { return true; }
    @Override public boolean supportsSchemasInIndexDefinitions() { return true; }
    @Override public boolean supportsSchemasInPrivilegeDefinitions() { return false; }
    @Override public boolean supportsCatalogsInDataManipulation() { return false; }
    @Override public boolean supportsCatalogsInProcedureCalls() { return false; }
    @Override public boolean supportsCatalogsInTableDefinitions() { return false; }
    @Override public boolean supportsCatalogsInIndexDefinitions() { return false; }
    @Override public boolean supportsCatalogsInPrivilegeDefinitions() { return false; }
    @Override public boolean supportsPositionedDelete() { return false; }
    @Override public boolean supportsPositionedUpdate() { return false; }
    @Override public boolean supportsSelectForUpdate() { return false; }
    @Override public boolean supportsStoredProcedures() { return true; }
    @Override public boolean supportsSubqueriesInComparisons() { return true; }
    @Override public boolean supportsSubqueriesInExists() { return true; }
    @Override public boolean supportsSubqueriesInIns() { return true; }
    @Override public boolean supportsSubqueriesInQuantifieds() { return true; }
    @Override public boolean supportsCorrelatedSubqueries() { return true; }
    @Override public boolean supportsUnion() { return true; }
    @Override public boolean supportsUnionAll() { return true; }
    @Override public boolean supportsOpenCursorsAcrossCommit() { return false; }
    @Override public boolean supportsOpenCursorsAcrossRollback() { return false; }
    @Override public boolean supportsOpenStatementsAcrossCommit() { return true; }
    @Override public boolean supportsOpenStatementsAcrossRollback() { return true; }
    @Override public int getMaxBinaryLiteralLength() { return 0; }
    @Override public int getMaxCharLiteralLength() { return 0; }
    @Override public int getMaxColumnNameLength() { return 0; }
    @Override public int getMaxColumnsInGroupBy() { return 0; }
    @Override public int getMaxColumnsInIndex() { return 0; }
    @Override public int getMaxColumnsInOrderBy() { return 0; }
    @Override public int getMaxColumnsInSelect() { return 0; }
    @Override public int getMaxColumnsInTable() { return 0; }
    @Override public int getMaxConnections() { return 0; }
    @Override public int getMaxCursorNameLength() { return 0; }
    @Override public int getMaxIndexLength() { return 0; }
    @Override public int getMaxSchemaNameLength() { return 0; }
    @Override public int getMaxProcedureNameLength() { return 0; }
    @Override public int getMaxCatalogNameLength() { return 0; }
    @Override public int getMaxRowSize() { return 0; }
    @Override public boolean doesMaxRowSizeIncludeBlobs() { return true; }
    @Override public int getMaxStatementLength() { return 0; }
    @Override public int getMaxStatements() { return 0; }
    @Override public int getMaxTableNameLength() { return 0; }
    @Override public int getMaxTablesInSelect() { return 0; }
    @Override public int getMaxUserNameLength() { return 0; }
    @Override public int getDefaultTransactionIsolation() { return Connection.TRANSACTION_REPEATABLE_READ; }
    @Override public boolean supportsTransactions() { return true; }
    @Override public boolean supportsTransactionIsolationLevel(int level) { return level == Connection.TRANSACTION_REPEATABLE_READ; }
    @Override public boolean supportsDataDefinitionAndDataManipulationTransactions() { return true; }
    @Override public boolean supportsDataManipulationTransactionsOnly() { return false; }
    @Override public boolean dataDefinitionCausesTransactionCommit() { return false; }
    @Override public boolean dataDefinitionIgnoredInTransactions() { return false; }
    @Override public boolean supportsResultSetType(int type) { return type == ResultSet.TYPE_FORWARD_ONLY; }
    @Override public boolean supportsResultSetConcurrency(int type, int concurrency) {
        return type == ResultSet.TYPE_FORWARD_ONLY && concurrency == ResultSet.CONCUR_READ_ONLY;
    }
    @Override public boolean ownUpdatesAreVisible(int type) { return false; }
    @Override public boolean ownDeletesAreVisible(int type) { return false; }
    @Override public boolean ownInsertsAreVisible(int type) { return false; }
    @Override public boolean othersUpdatesAreVisible(int type) { return false; }
    @Override public boolean othersDeletesAreVisible(int type) { return false; }
    @Override public boolean othersInsertsAreVisible(int type) { return false; }
    @Override public boolean updatesAreDetected(int type) { return false; }
    @Override public boolean deletesAreDetected(int type) { return false; }
    @Override public boolean insertsAreDetected(int type) { return false; }
    @Override public boolean supportsBatchUpdates() { return true; }
    @Override public boolean supportsSavepoints() { return true; }
    @Override public boolean supportsNamedParameters() { return false; }
    @Override public boolean supportsMultipleOpenResults() { return false; }
    @Override public boolean supportsGetGeneratedKeys() { return false; }
    @Override public boolean supportsResultSetHoldability(int holdability) { return holdability == ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    @Override public int getResultSetHoldability() { return ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    @Override public int getSQLStateType() { return sqlStateSQL; }
    @Override public boolean locatorsUpdateCopy() { return false; }
    @Override public boolean supportsStatementPooling() { return false; }
    @Override public RowIdLifetime getRowIdLifetime() { return RowIdLifetime.ROWID_UNSUPPORTED; }
    @Override public boolean supportsStoredFunctionsUsingCallSyntax() { return false; }
    @Override public boolean autoCommitFailureClosesAllResultSets() { return false; }
    @Override public boolean generatedKeyAlwaysReturned() { return false; }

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
