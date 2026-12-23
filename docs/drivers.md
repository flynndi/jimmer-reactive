# Database drivers

Choose the SQL dialect for the database family and the adapter for the wire protocol.
The same SQL plan can use different markers, values and generated-key paths on each driver.
For framework wiring see [Quarkus](quarkus.md) and [Spring Boot](spring-boot.md).
For cursors, prefetch and supported Fetcher shapes see [streaming](streaming.md).

## Supported combinations

The [version catalog](../gradle/libs.versions.toml) pins the test drivers. The Vert.x column gives the suffix in
`io.vertx:vertx-<suffix>-client` and `io.quarkus:quarkus-reactive-<suffix>-client`.
The R2DBC column gives the application driver coordinates. Add only the drivers the application uses.

| Product | Quarkus `db-kind` | Vert.x 5.2.3 | R2DBC | Database suite |
| --- | --- | --- | --- | --- |
| PostgreSQL | `postgresql` | `pg` | `org.postgresql:r2dbc-postgresql` | `postgresTest` |
| MySQL | `mysql` | `mysql` | `io.asyncer:r2dbc-mysql` | `mysqlTest` |
| MariaDB | `mariadb` | `mysql` | `org.mariadb:r2dbc-mariadb` | `mariadbTest` |
| SQL Server | `mssql` | `mssql` | `io.r2dbc:r2dbc-mssql` | `sqlserverTest` |
| Oracle | `oracle` | `oracle` | `com.oracle.database.r2dbc:oracle-r2dbc` | `oracleTest` |
| H2 in memory | `h2` in the demo | JDBC bridge for examples only | `io.r2dbc:r2dbc-h2` | `h2Test` |

The shared database contract covers five Vert.x and six R2DBC combinations. The Quarkus H2
example uses a JDBC worker pool and an H2 dialect. It supports ordinary reads and writes, including
pagination, and rejects `stream()`. Keep the R2DBC H2 tests in memory. Both Oracle clients bring an
Oracle JDBC dependency. Keep that dependency confined to applications and suites selecting Oracle.

## Product selection and ownership

- [DatabaseProduct](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/DatabaseProduct.java) normalizes metadata and owns the supported product set.
  A dialect class in the copied SQL sources alone does not imply driver support. The built-in SQLite and TiDB
  dialects are rejected. Keep custom dialect subclasses usable and reject conflicting built-in products before SQL.
- [VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) inspects `databaseMetadata()` inside the connection
  operation. An explicit Vert.x `Driver` controls placeholder rendering. When metadata is missing, the MySQL
  driver alone cannot distinguish MySQL from MariaDB. Configure the actual product at the framework boundary.
  The H2 fallback requires the JDBC bridge, an H2 dialect and no native driver.
- [R2dbcDriver](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcDriver.java) can resolve `ConnectionFactory.getMetadata()` without borrowing a connection.
  Pass the enum explicitly when a factory wrapper hides the product. Wrapping a raw connection can also
  use its product name. Metadata for an actual server can include the edition and version.
- The `manager(pool)` and `manager(factory)` helpers borrow per operation. A supplied connection stays
  caller-owned. Use the [framework transaction managers](transaction.md) to enlist in an existing transaction.
  The R2DBC adapter carries the subscriber context into the driver and checks transaction participation.
  The Vert.x adapter dispatches transaction work to its captured owner context and checks transaction identity.

## SQL rendering and binding

[StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java) calls `connection.renderSql` before handing the statement
to the executor. Keep SQL structure, paging, locking, conflict syntax and RETURNING projections in the
[Jimmer dialects](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/dialect). The driver adapter owns wire markers and argument encoding.

| Product | First Vert.x marker | First R2DBC marker | Single-row identity insert |
| --- | --- | --- | --- |
| PostgreSQL | `$1` | `$1` | Read the row from `RETURNING` |
| MySQL | `?` | `?` | Vert.x `LAST_INSERTED_ID` or R2DBC `returnGeneratedValues(column)` |
| MariaDB | `?` | `?` | Same Vert.x key path as MySQL, separate MariaDB R2DBC driver |
| SQL Server | `@P1` | `@P0` | Read `OUTPUT INSERTED` before `VALUES` |
| Oracle | `?` | `:P0` | Request the physical ID column and validate the returned key |
| H2 | `?` in the demo | `$1` | Read the row from `FINAL TABLE` |

[ParameterMarkers](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkers.java) expects **exclusive end offsets** from the SQL builder.
Search backward for the last `?` inside each parameter fragment. For example, `?::jsonb` becomes `$1::jsonb`.
Preserve question marks in literals and SQL operators. SQL Server and Oracle R2DBC bind by name (`P0`),
without the marker prefix. Update [marker tests](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkersTest.java) when changing the renderer.

- The default executor unwraps Jimmer literals. Keep [R2dbcReactiveExecutor](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveExecutor.java)
  outside that conversion so `DbLiteral.DbNull` retains its boxed SQL type as `Parameters.in(type)`.
  Raw untyped nulls fail on non-PostgreSQL R2DBC bindings. Apply the same conversion to all executor methods.
- PostgreSQL shares [temporal and array conversion](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresParameters.java) and a
  [JSONB wrapper](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresJsonDialect.java). [VertxPostgresDialect](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxPostgresDialect.java)
  distinguishes `Tuple.JSON_NULL` from SQL NULL. [R2dbcPostgresDialect](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcPostgresDialect.java)
  binds the driver's `Json` and disables array equality for JSONB and binary elements.
- Decode by column index so duplicate names work. [R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java)
  snapshots values inside `Result.map`, copies binary data and reads PostgreSQL JSON as text while the row is valid.
  Vert.x converts `Buffer` to bytes and `Numeric` to its decimal or NaN representation.
  Leave application-specific conversions to Jimmer scalar providers.

## Writes and errors

1. [InsertPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/InsertPlan.java) and `StatementExecution.insert` choose the result shape.
   A sequence runs on the write connection before the insert. Check that a plain insert with an assigned ID
   affects one row. Check cardinality, ID identity and numeric range when a row or generated key comes back.
2. [MySqlGeneratedKeys](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/MySqlGeneratedKeys.java) requires one successful insert and a positive key.
   [OracleGeneratedKeys](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/OracleGeneratedKeys.java) validates the requested column and a numeric value.
   An unspecified Oracle key can produce a ROWID. Never retry an insert to recover an ambiguous key.
3. [Batch saves](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveBatchEntitySaveCommandImpl.java) require both dialect support and ordered
   per-input results for fast batch returning. Only Vert.x PostgreSQL advertises that capability.
   Preserve empty results and original positions across shape groups. R2DBC consumes results sequentially.
4. [MariaDbDialect](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/dialect/MariaDbDialect.java) uses conservative locking by default. Its versioned
   constructor enables wait options from 10.3 and `SKIP LOCKED` from 10.6. Check trigger restrictions in
   [ReactiveMiddleTableOperator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMiddleTableOperator.java) before changing pair batching.
   MySQL and MariaDB use single pairs when listeners need exact link events.
5. [SaveErrors](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveErrors.java) uses savepoints for transactions that abort on error. Both PostgreSQL
   adapters expose savepoints and structured unique-constraint information. Keep vendor exceptions behind
   the driver boundary. A failed rollback prevents further conflict diagnosis.

## Schema and regression checks

[ReactiveDatabaseValidator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveDatabaseValidator.java) requires an identifiable product and a
matching dialect family. [DatabaseMetadata](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/DatabaseMetadata.java) and [CatalogQuery](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/CatalogQuery.java)
read vendor catalogs through the reactive connection. Identify PostgreSQL relations by OID and other
tables by physical schema and table name. Preserve the requested schema even when the same unqualified
table exists on the default search path. Transaction cache invalidation uses framework transaction
ownership and does not require MySQL `performance_schema` transaction events.

When extending a driver, change its metadata and bind tests first, including a classpath without unrelated vendors.
Then run the product suite from the table and `checkDatabaseDependencies` as described in [testing](testing.md).
The shared [DatabaseTests](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/DatabaseTests.java) cover types, ordered writes, rollback, cancellation, events,
schema validation and cache invalidation. Add adapter-specific assertions for generated keys and streaming.
Recheck the corresponding framework suite separately when changing transaction or startup behavior.
