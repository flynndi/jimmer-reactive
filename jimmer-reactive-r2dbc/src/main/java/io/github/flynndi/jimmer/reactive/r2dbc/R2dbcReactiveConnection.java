package io.github.flynndi.jimmer.reactive.r2dbc;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.function.Predicate;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.R2dbcType;
import io.r2dbc.spi.Result;
import io.r2dbc.spi.Row;
import io.r2dbc.spi.RowMetadata;
import io.r2dbc.spi.ValidationDepth;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

/**
 * R2DBC adapter. The caller owns the supplied connection and its transaction.
 * Use with {@link R2dbcReactiveExecutor} to preserve SQL NULL types.
 */
public final class R2dbcReactiveConnection implements ReactiveConnection {

    private final Connection connection;
    private final R2dbcDriver driver;
    private final ContextView context;
    private final boolean transactionAllowed;

    public R2dbcReactiveConnection(Connection connection) {
        this(connection, Context.empty(), true);
    }

    public R2dbcReactiveConnection(Connection connection, R2dbcDriver driver) {
        this(connection, driver, Context.empty(), true);
    }

    public R2dbcReactiveConnection(Connection connection, ContextView context, boolean transactionAllowed) {
        this(connection, R2dbcDriver.forProduct(productName(connection)), context, transactionAllowed);
    }

    /** Framework scopes can rule out a transaction even when auto-commit is disabled. */
    public R2dbcReactiveConnection(Connection connection, R2dbcDriver driver, ContextView context, boolean transactionAllowed) {
        this.connection = Objects.requireNonNull(connection, "connection");
        this.driver = Objects.requireNonNull(driver, "driver");
        this.context = Objects.requireNonNull(context, "context");
        this.transactionAllowed = transactionAllowed;
    }

    /** Recheck an explicit connection against the transaction of the current subscriber. */
    public R2dbcReactiveConnection withContext(ContextView context, Predicate<Connection> participates) {
        return new R2dbcReactiveConnection(connection, driver, context, transactionAllowed && participates.test(connection));
    }

    /** Standalone use only. Framework-managed transactions supply their own connection manager. */
    public static ReactiveConnectionManager manager(ConnectionFactory factory) {
        return manager(factory, R2dbcDriver.from(factory));
    }

    public static ReactiveConnectionManager manager(ConnectionFactory factory, R2dbcDriver driver) {
        Objects.requireNonNull(factory, "factory");
        Objects.requireNonNull(driver, "driver");
        return ReactiveConnectionManager.of(
                () -> Mono.from(factory.create()).map(c -> new R2dbcReactiveConnection(c, driver)).toFuture(),
                borrowed -> Mono.from(borrowed.connection.close()).toFuture());
    }

    @Override
    public @Nullable String databaseProductName() {
        return productName(connection);
    }

    private static @Nullable String productName(Connection connection) {
        var metadata = connection.getMetadata();
        return metadata != null ? metadata.getDatabaseProductName() : null;
    }

    boolean isPostgres() {
        return driver == R2dbcDriver.POSTGRESQL;
    }

    @Override
    public void validateDialect(Dialect dialect) {
        driver.validate(dialect);
    }

    @Override
    public boolean isTransactionActive() {
        return transactionAllowed && !connection.isAutoCommit();
    }

    @Override
    public CompletionStage<@Nullable Savepoint> createSavepoint() {
        return isPostgres() && isTransactionActive() ? PostgresSavepoint.create(connection, context)
                : ReactiveConnection.super.createSavepoint();
    }

    @Override
    public @Nullable UniqueConstraintViolation uniqueConstraintViolation(Throwable error) {
        return isPostgres() ? PostgresErrors.uniqueViolation(error) : null;
    }

    @Override
    public String renderSql(String sql, @Nullable List<Integer> variablePositions, int parameterCount) {
        return driver.markers == null ? Objects.requireNonNull(sql, "sql")
                : driver.markers.render(sql, variablePositions, parameterCount);
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args) {
        return rows(sql, args, null).contextWrite(context).toFuture();
    }

    @Override
    public @Nullable Executor streamBatchExecutor() {
        // PostgreSQL queues the next statement until the root exchange has finished.
        return driver == R2dbcDriver.ORACLE ? Runnable::run : null;
    }

    @Override
    public CompletionStage<Void> stream(String sql, List<@Nullable Object> args, int batchSize,
            Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
        if (batchSize <= 0)
            return CompletableFuture.failedFuture(new IllegalArgumentException("Stream batch size must be positive"));
        if (!driver.supportsStreaming())
            return CompletableFuture.failedFuture(new UnsupportedOperationException(
                    "Streaming is not enabled for R2DBC " + driver));
        if (!isTransactionActive())
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "Streaming requires an active R2DBC transaction"));
        var rows = queryRows(sql, args, null, batchSize).contextWrite(context);
        return new R2dbcRowStream(rows, subscriber, this::afterCancel).subscribe();
    }

    // R2DBC cancel has no acknowledgement. Wait for a round trip on the same session
    // before handing it back to the transaction owner.
    private Mono<Void> afterCancel(@Nullable Throwable failure) {
        // A PostgreSQL ErrorResponse aborts the transaction. Only its owner can recover it.
        if (isPostgres() && failure != null && PostgresErrors.isServerError(failure))
            return Mono.empty();
        return Mono.defer(() -> {
            if (!isTransactionActive())
                return Mono.empty();
            return Mono.from(connection.validate(ValidationDepth.REMOTE))
                    .filter(Boolean.TRUE::equals)
                    .switchIfEmpty(
                            Mono.error(() -> new IllegalStateException(driver + " validation failed after cancellation")))
                    .then();
        }).contextWrite(context);
    }

    @Override
    public CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<@Nullable Object>> batch) {
        if (batch.size() == 1) {
            return select(sql, batch.getFirst()).thenApply(List::of);
        }
        // Keep each RETURNING result with its tuple, even when ON CONFLICT returns no row.
        return Flux.fromIterable(batch)
                .concatMap(args -> rows(sql, args, null), 1)
                .collectList().contextWrite(context).toFuture();
    }

    private Mono<ReactiveResultSet> rows(String sql, List<@Nullable Object> args, @Nullable String column) {
        return queryRows(sql, args, column, 0).collectList().map(ReactiveResultSet::new);
    }

    private Flux<ReactiveResultSet.Row> queryRows(String sql, List<@Nullable Object> args, @Nullable String column,
            int fetchSize) {
        // Keep SQL quoting in returnGeneratedValues, but compare the physical name reported by Oracle.
        String expected = driver == R2dbcDriver.ORACLE && column != null
                ? OracleDialect.generatedKeyColumn(column)
                : null;
        return execute(sql, args, column, fetchSize)
                .concatMap(result -> result.map((row, metadata) -> snapshot(row, metadata, expected, fetchSize > 0)), 1);
    }

    @Override
    public CompletionStage<Integer> update(String sql, List<@Nullable Object> args) {
        return execute(sql, args, null, 0)
                .concatMap(Result::getRowsUpdated, 1)
                .reduce(0, R2dbcReactiveConnection::addCount)
                .contextWrite(context).toFuture();
    }

    static int addCount(int total, long count) {
        return Math.addExact(total, Math.toIntExact(count));
    }

    @Override
    public boolean supportsGeneratedKeys() {
        return driver.supportsGeneratedKeys();
    }

    @Override
    public CompletionStage<Object> insertReturningKey(String sql, List<@Nullable Object> args, String column) {
        return Mono.defer(() -> {
            if (!supportsGeneratedKeys())
                throw new UnsupportedOperationException("Generated keys are not enabled for " + driver);
            if (column.isBlank())
                throw new IllegalArgumentException("A generated column name is required");
            return rows(sql, args, column);
        }).map(result -> {
            var rows = result.rows();
            var key = rows.size() == 1 ? rows.getFirst().get(0) : null;
            if (!driver.hasGeneratedKey(key))
                throw new ExecutionException("INSERT must return exactly one generated key for " + column);
            return key;
        }).contextWrite(context).toFuture();
    }

    private Flux<? extends Result> execute(String sql, List<@Nullable Object> args, @Nullable String generatedColumn,
            int fetchSize) {
        return Flux.defer(() -> {
            if (fetchSize > 0 && !isTransactionActive())
                throw new IllegalStateException("The R2DBC transaction ended before the first request");
            var statement = connection.createStatement(sql);
            if (fetchSize > 0)
                statement = statement.fetchSize(fetchSize);
            if (generatedColumn != null)
                statement = statement.returnGeneratedValues(generatedColumn);
            for (int i = 0; i < args.size(); i++)
                driver.bind(statement, i, args.get(i));
            return statement.execute();
        });
    }

    // R2DBC rows expire when the mapping callback returns. Names need not be unique.
    private ReactiveResultSet.Row snapshot(Row row, RowMetadata metadata, @Nullable String expected, boolean streaming) {
        var columns = metadata.getColumnMetadatas();
        if (expected != null && (columns.size() != 1 || !expected.equals(columns.getFirst().getName())))
            throw new ExecutionException("Expected one generated column named " + expected);
        Object[] values = new Object[columns.size()];
        for (int i = 0; i < values.length; i++) {
            // Reading a temporary Oracle LOB can leave JDBC cleanup pending after the cursor closes.
            if (streaming && driver == R2dbcDriver.ORACLE) {
                var type = columns.get(i).getType();
                if (type == R2dbcType.CLOB || type == R2dbcType.NCLOB || type == R2dbcType.BLOB)
                    throw new UnsupportedOperationException("Oracle streaming does not support LOB columns");
            }
            // Decode JSON here, even if the driver is configured to retain attached buffers.
            Object value = isPostgres() ? switch (columns.get(i).getType().getName()) {
                case "JSON", "JSONB" -> row.get(i, String.class);
                default -> row.get(i);
            } : row.get(i);
            if (value instanceof ByteBuffer buffer) {
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(buffer.position(), bytes);
                value = bytes;
            } else if (value instanceof byte[] bytes) {
                value = bytes.clone();
            }
            values[i] = value;
        }
        return index -> values[index];
    }
}
