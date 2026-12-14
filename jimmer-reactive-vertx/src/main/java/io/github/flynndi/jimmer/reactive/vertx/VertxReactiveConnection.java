package io.github.flynndi.jimmer.reactive.vertx;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.jackson.ClassUtils;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.github.flynndi.jimmer.reactive.runtime.ParameterMarkers;
import io.github.flynndi.jimmer.reactive.runtime.PostgresParameters;
import io.vertx.core.buffer.Buffer;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import io.vertx.sqlclient.data.Numeric;
import io.vertx.sqlclient.spi.Driver;

/** Adapts a Vert.x connection without taking ownership of it or its transaction. */
public final class VertxReactiveConnection implements ReactiveConnection {

    // Check the classpath before Native Image links helpers that reference optional driver classes.
    private static final boolean POSTGRES_AVAILABLE = ClassUtils.classExists("io.vertx.pgclient.PgException");
    private static final boolean ORACLE_AVAILABLE = ClassUtils.classExists("io.vertx.oracleclient.OracleClient");
    private static final boolean MYSQL_AVAILABLE = ClassUtils.classExists("io.vertx.mysqlclient.MySQLClient");

    private static final String INTEGRITY_CONSTRAINT_VIOLATION_CLASS = "23";

    private static final ParameterMarkers SQL_SERVER = (sql, index) -> sql.append("@P").append(index + 1);

    private final SqlConnection connection;

    private final @Nullable Driver<?> driver;

    private @Nullable DatabaseProduct product;

    public VertxReactiveConnection(SqlConnection connection) {
        this(connection, null);
    }

    /** An explicit driver determines the placeholder syntax even if the connection hides its metadata. */
    public VertxReactiveConnection(SqlConnection connection, @Nullable Driver<?> driver) {
        this.connection = Objects.requireNonNull(connection, "connection");
        this.driver = driver;
    }

    /** Borrows a connection for each operation. The application retains ownership of the pool. */
    public static ReactiveConnectionManager manager(Pool pool) {
        return manager(pool, null);
    }

    public static ReactiveConnectionManager manager(Pool pool, @Nullable Driver<?> driver) {
        Objects.requireNonNull(pool, "pool");
        return ReactiveConnectionManager.of(
                () -> pool.getConnection().map(c -> new VertxReactiveConnection(c, driver)).toCompletionStage(),
                borrowed -> borrowed.connection.close().toCompletionStage());
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args) {
        return connection.preparedQuery(sql).execute(tuple(args)).map(VertxReactiveConnection::rows).toCompletionStage();
    }

    private static ReactiveResultSet rows(RowSet<Row> rows) {
        var result = new ArrayList<ReactiveResultSet.Row>(rows.size());
        for (var row : rows) {
            result.add(index -> {
                Object value = row.getValue(index);
                if (value instanceof Buffer buffer)
                    return buffer.getBytes();
                if (value instanceof Numeric numeric)
                    return numeric.isNaN() ? Double.NaN : numeric.bigDecimalValue();
                return value;
            });
        }
        return new ReactiveResultSet(result);
    }

    @Override
    public CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<@Nullable Object>> bindings) {
        if (bindings.isEmpty())
            return CompletableFuture.completedFuture(List.of());
        var tuples = bindings.stream().map(this::tuple).toList();
        return connection.preparedQuery(sql).executeBatch(tuples)
                .map(first -> batchRows(first, tuples.size())).toCompletionStage();
    }

    static List<ReactiveResultSet> batchRows(RowSet<Row> first, int expected) {
        List<ReactiveResultSet> result = new ArrayList<>(expected);
        for (var current = first; current != null; current = current.next()) {
            if (result.size() == expected)
                throw new ExecutionException("More than " + expected + " batch results");
            result.add(rows(current));
        }
        if (result.size() != expected)
            throw new ExecutionException("Expected " + expected + " batch results, got " + result.size());
        return result;
    }

    @Override
    public CompletionStage<Integer> update(String sql, List<@Nullable Object> args) {
        return connection.preparedQuery(sql).execute(tuple(args)).map(rows -> rows.rowCount()).toCompletionStage();
    }

    @Override
    public boolean supportsBatchReturning() {
        return product() == DatabaseProduct.POSTGRESQL;
    }

    @Override
    public boolean supportsGeneratedKeys() {
        var database = product();
        if (database == DatabaseProduct.ORACLE)
            return ORACLE_AVAILABLE;
        return (database == DatabaseProduct.MYSQL || database == DatabaseProduct.MARIADB) && MYSQL_AVAILABLE;
    }

    @Override
    public CompletionStage<Object> insertReturningKey(String sql, List<@Nullable Object> args, String column) {
        if (!supportsGeneratedKeys())
            return ReactiveConnection.super.insertReturningKey(sql, args, column);
        if (column.isBlank())
            return CompletableFuture.failedFuture(new IllegalArgumentException("A generated column name is required"));
        if (ORACLE_AVAILABLE && product() == DatabaseProduct.ORACLE)
            return OracleGeneratedKeys.insert(connection, sql, tuple(args), column);
        if (MYSQL_AVAILABLE)
            return connection.preparedQuery(sql).execute(tuple(args))
                    .map(rows -> MySqlGeneratedKeys.read(rows, column)).toCompletionStage();
        return ReactiveConnection.super.insertReturningKey(sql, args, column);
    }

    Tuple tuple(List<@Nullable Object> args) {
        boolean postgres = product() == DatabaseProduct.POSTGRESQL;
        Tuple tuple = Tuple.tuple();
        for (Object arg : args) {
            Object value = postgres ? PostgresParameters.convert(arg) : arg;
            tuple.addValue(value instanceof byte[] bytes ? Buffer.buffer(bytes) : value);
        }
        return tuple;
    }

    @Override
    public @Nullable String databaseProductName() {
        try {
            var meta = connection.databaseMetadata();
            return meta != null ? meta.productName() : null;
        } catch (UnsupportedOperationException ex) {
            return null;
        }
    }

    // Resolve inside the managed operation, so a failed lookup still releases the connection.
    private @Nullable DatabaseProduct product() {
        if (product == null) {
            var name = databaseProductName();
            var resolved = DatabaseProduct.fromName(name);
            if (resolved == DatabaseProduct.H2)
                throw new IllegalArgumentException("No supported Vert.x Driver for H2");
            if (resolved == null) {
                if (driver == null)
                    throw new IllegalArgumentException("Unknown Vert.x product '" + name +
                            "'. Supply an explicit Driver if a wrapper hides metadata");
                // A MySQL driver alone cannot distinguish MySQL from MariaDB.
                if (name == null && isType(driver, "io.vertx.pgclient.spi.PgDriver"))
                    resolved = DatabaseProduct.POSTGRESQL;
                else if (name == null && isType(driver, "io.vertx.oracleclient.spi.OracleDriver"))
                    resolved = DatabaseProduct.ORACLE;
            }
            product = resolved;
        }
        return product;
    }

    @Override
    public void validateDialect(Dialect dialect) {
        var database = product();
        if (database != null)
            database.validate(dialect, VertxPostgresDialect.class);
    }

    @Override
    public String renderSql(String sql, List<Integer> variablePositions, int parameterCount) {
        if (driver != null) {
            // Jimmer binds a new value for every occurrence, so the zero-based indices match.
            ParameterMarkers markers = (out, index) -> driver.appendQueryPlaceholder(out, index, index);
            return markers.render(sql, variablePositions, parameterCount);
        }
        return switch (product()) {
            case POSTGRESQL -> ParameterMarkers.POSTGRES.render(sql, variablePositions, parameterCount);
            case SQL_SERVER -> SQL_SERVER.render(sql, variablePositions, parameterCount);
            case MYSQL, MARIADB, ORACLE -> Objects.requireNonNull(sql, "sql");
            default -> throw new IllegalArgumentException("Expected a supported Vert.x product");
        };
    }

    @Override
    public CompletionStage<@Nullable Savepoint> createSavepoint() {
        if (isTransactionActive() && product() == DatabaseProduct.POSTGRESQL) {
            return PostgresSavepoint.create(connection);
        }
        return ReactiveConnection.super.createSavepoint();
    }

    @Override
    public @Nullable UniqueConstraintViolation uniqueConstraintViolation(Throwable error) {
        if (!(error instanceof DatabaseException db)) {
            return null;
        }
        String state = db.getSqlState();
        if (state == null || !state.startsWith(INTEGRITY_CONSTRAINT_VIOLATION_CLASS)) {
            return null;
        }
        return POSTGRES_AVAILABLE && isType(db, "io.vertx.pgclient.PgException") && product() == DatabaseProduct.POSTGRESQL
                ? PostgresErrors.uniqueViolation(db)
                : null;
    }

    // Check the actual driver type without linking optional clients.
    private static boolean isType(Object value, String name) {
        for (Class<?> type = value.getClass(); type != null; type = type.getSuperclass()) {
            if (type.getName().equals(name))
                return true;
        }
        return false;
    }

    /** Reflects transactions started through the Vert.x API on this connection. */
    @Override
    public boolean isTransactionActive() {
        return connection.transaction() != null;
    }
}
