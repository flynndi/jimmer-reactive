package io.github.flynndi.jimmer.reactive.vertx;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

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
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import io.vertx.sqlclient.data.Numeric;
import io.vertx.sqlclient.spi.Driver;

/**
 * Adapts a Vert.x connection without taking ownership of it or its transaction.
 * An adapter created on a Vert.x context inside an active transaction is scoped to that
 * transaction. A callback resuming on another thread submits SQL on the original context.
 */
public final class VertxReactiveConnection implements ReactiveConnection {

    // Check the classpath before Native Image links helpers that reference optional driver classes.
    private static final boolean POSTGRES_AVAILABLE = ClassUtils.classExists("io.vertx.pgclient.PgException");
    private static final boolean ORACLE_AVAILABLE = ClassUtils.classExists("io.vertx.oracleclient.OracleClient");
    private static final boolean JDBC_AVAILABLE = ClassUtils.classExists("io.vertx.jdbcclient.JDBCPool");
    private static final boolean MYSQL_AVAILABLE = ClassUtils.classExists("io.vertx.mysqlclient.MySQLClient");

    private static final String POSTGRES_DRIVER = "io.vertx.pgclient.spi.PgDriver";
    private static final String MYSQL_DRIVER = "io.vertx.mysqlclient.spi.MySQLDriver";
    private static final String INTEGRITY_CONSTRAINT_VIOLATION_CLASS = "23";

    private static final ParameterMarkers SQL_SERVER = (sql, index) -> sql.append("@P").append(index + 1);

    private final SqlConnection connection;

    private final @Nullable Driver<?> driver;

    private final @Nullable Context owner;
    private final @Nullable Transaction transaction;
    private @Nullable BooleanSupplier cancelled;

    private @Nullable DatabaseProduct product;

    public VertxReactiveConnection(SqlConnection connection) {
        this(connection, null);
    }

    /** An explicit driver determines the placeholder syntax even if the connection hides its metadata. */
    public VertxReactiveConnection(SqlConnection connection, @Nullable Driver<?> driver) {
        this.connection = Objects.requireNonNull(connection, "connection");
        this.driver = driver;
        // A pool callback runs on the owning context. Wrapping a connection before begin()
        // must still allow its caller to start a transaction later.
        var context = Vertx.currentContext();
        transaction = context == null ? null : connection.transaction();
        owner = transaction == null ? null : context;
    }

    /** Borrows a connection for each operation. The application retains ownership of the pool. */
    public static ReactiveConnectionManager manager(Pool pool) {
        return manager(pool, null);
    }

    public static ReactiveConnectionManager manager(Pool pool, @Nullable Driver<?> driver) {
        Objects.requireNonNull(pool, "pool");
        var connections = ReactiveConnectionManager.of(
                () -> pool.getConnection().map(c -> new VertxReactiveConnection(c, driver)).toCompletionStage(),
                borrowed -> borrowed.connection.close().toCompletionStage());
        return new ReactiveConnectionManager() {
            @Override
            public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
                return execute(null, work);
            }

            @Override
            public <R> CompletionStage<R> executeCancellable(@Nullable ReactiveConnection existing,
                    BiFunction<ReactiveConnection, BooleanSupplier, CompletionStage<R>> work) {
                if (existing != null)
                    return ReactiveConnectionManager.super.executeCancellable(existing, work);
                Objects.requireNonNull(work, "work");
                return connections.executeCancellable(null, (db, cancelled) -> {
                    // The adapter is new for each borrow. Keep the manager's cancellation signal
                    // until queued callbacks have run and the underlying operation has drained.
                    ((VertxReactiveConnection) db).cancelled = cancelled;
                    return work.apply(db, cancelled);
                });
            }
        };
    }

    private <T> CompletionStage<T> submit(Supplier<CompletionStage<T>> statement) {
        if (owner != null && (Vertx.currentContext() != owner || !Context.isOnEventLoopThread())) {
            return CompletableFuture.completedFuture(null).thenComposeAsync(
                    ignored -> dispatch(statement), command -> owner.runOnContext(v -> command.run()));
        }
        return dispatch(statement);
    }

    // Check on the same context turn that submits the command, including after asynchronous listeners.
    private <T> CompletionStage<T> dispatch(Supplier<CompletionStage<T>> statement) {
        var failure = rejection(false);
        return failure == null ? statement.get() : CompletableFuture.failedFuture(failure);
    }

    // Cleanup survives cancellation, but must never send a command in a replacement transaction.
    @Nullable
    RuntimeException rejection(boolean cleanup) {
        if (!cleanup && cancelled != null && cancelled.getAsBoolean())
            return new CancellationException();
        if (transaction != null && transaction != connection.transaction())
            return new IllegalStateException("The owning Vert.x transaction has ended");
        return null;
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args) {
        return submit(() -> connection.preparedQuery(sql).execute(tuple(args))
                .map(VertxReactiveConnection::rows).toCompletionStage());
    }

    /** Framework transactions can cancel and drain cursors and their outstanding batch work. */
    public interface CursorTransaction extends Transaction {
        void register(Flow.Subscription subscription, CompletionStage<Void> done);
    }

    @Override
    public CompletionStage<Void> withStreamBatches(Flow.Subscription subscription,
            Supplier<CompletionStage<Void>> read) {
        if (!(transaction instanceof CursorTransaction managed))
            return read.get();
        return submit(() -> {
            var work = read.get();
            // EOF can start an asynchronous tail batch. Its outcome belongs to the query.
            // The cursor registers its own close failures, even when first(n) cancels the query.
            managed.register(subscription, work.handle((ignored, error) -> null));
            return work;
        });
    }

    @Override
    public @Nullable Executor streamBatchExecutor() {
        if (!supportsFollowUpQueries())
            return null;
        return task -> {
            if (owner == null || Vertx.currentContext() == owner && Context.isOnEventLoopThread())
                task.run();
            else
                owner.runOnContext(ignored -> task.run());
        };
    }

    private boolean supportsFollowUpQueries() {
        return switch (product()) {
            case POSTGRESQL -> POSTGRES_AVAILABLE && (driver == null || isType(driver, POSTGRES_DRIVER));
            case MYSQL, MARIADB -> MYSQL_AVAILABLE && (driver == null || isType(driver, MYSQL_DRIVER));
            case null, default -> false;
        };
    }

    /** Capture this adapter in the active transaction's context. Other threads may request and cancel. */
    @Override
    public CompletionStage<Void> stream(String sql, List<@Nullable Object> args, int batchSize,
            Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
        return submit(() -> {
            if (batchSize <= 0)
                return CompletableFuture.failedFuture(new IllegalArgumentException("Stream batch size must be positive"));
            if (owner == null)
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "Create the Vert.x connection adapter on the context of an active transaction to stream rows"));
            if (product() == DatabaseProduct.H2)
                return CompletableFuture.failedFuture(new UnsupportedOperationException(
                        "The Vert.x JDBC bridge for H2 does not support streaming queries. Use execute() or pagination."));
            return new VertxCursor(this, owner, () -> connection.prepare(sql), tuple(args), batchSize, subscriber)
                    .subscribe(transaction);
        });
    }

    private static ReactiveResultSet rows(RowSet<Row> rows) {
        var result = new ArrayList<ReactiveResultSet.Row>(rows.size());
        for (var row : rows) {
            result.add(adaptRow(row));
        }
        return new ReactiveResultSet(result);
    }

    static ReactiveResultSet.Row adaptRow(Row row) {
        return index -> {
            Object value = row.getValue(index);
            if (value instanceof Buffer buffer)
                return buffer.getBytes();
            if (value instanceof Numeric numeric)
                return numeric.isNaN() ? Double.NaN : numeric.bigDecimalValue();
            return value;
        };
    }

    @Override
    public CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<@Nullable Object>> bindings) {
        if (bindings.isEmpty())
            return CompletableFuture.completedFuture(List.of());
        var tuples = bindings.stream().map(this::tuple).toList();
        return submit(() -> connection.preparedQuery(sql).executeBatch(tuples)
                .map(first -> batchRows(first, tuples.size())).toCompletionStage());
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
        return submit(() -> connection.preparedQuery(sql).execute(tuple(args))
                .map(rows -> rows.rowCount()).toCompletionStage());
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
            return submit(() -> OracleGeneratedKeys.insert(connection, sql, tuple(args), column));
        if (MYSQL_AVAILABLE)
            return submit(() -> connection.preparedQuery(sql).execute(tuple(args))
                    .map(rows -> MySqlGeneratedKeys.read(rows, column)).toCompletionStage());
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
            if (resolved == DatabaseProduct.H2 && (!JDBC_AVAILABLE || driver != null))
                throw new IllegalArgumentException("H2 requires a Vert.x JDBC pool without a native Driver");
            if (resolved == null) {
                if (driver == null)
                    throw new IllegalArgumentException("Unknown Vert.x product '" + name +
                            "'. Supply an explicit Driver if a wrapper hides metadata");
                // A MySQL driver alone cannot distinguish MySQL from MariaDB.
                if (name == null && isType(driver, POSTGRES_DRIVER))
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
        // Vert.x JDBC omits databaseMetadata(). Only an explicit H2 dialect can select its question-mark syntax.
        if (JDBC_AVAILABLE && product == null && driver == null && DatabaseProduct.H2.matches(dialect)
                && databaseProductName() == null) {
            product = DatabaseProduct.H2;
        }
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
            case MYSQL, MARIADB, ORACLE, H2 -> Objects.requireNonNull(sql, "sql");
            default -> throw new IllegalArgumentException("Expected a supported Vert.x product");
        };
    }

    @Override
    public CompletionStage<@Nullable Savepoint> createSavepoint() {
        if (isTransactionActive() && product() == DatabaseProduct.POSTGRESQL) {
            return PostgresSavepoint.create(this);
        }
        return ReactiveConnection.super.createSavepoint();
    }

    CompletionStage<Void> savepointCommand(String sql) {
        return submit(() -> connection.query(sql).execute().<Void> mapEmpty().toCompletionStage());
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

    /** A new transaction on the same connection does not reactivate a scoped adapter. */
    @Override
    public boolean isTransactionActive() {
        var current = connection.transaction();
        return current != null && (transaction == null || transaction == current);
    }
}
