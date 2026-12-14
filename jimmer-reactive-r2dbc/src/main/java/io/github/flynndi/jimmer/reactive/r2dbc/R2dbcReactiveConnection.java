package io.github.flynndi.jimmer.reactive.r2dbc;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Predicate;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.github.flynndi.jimmer.reactive.runtime.ParameterMarkers;
import io.github.flynndi.jimmer.reactive.runtime.PostgresJsonDialect.Jsonb;
import io.github.flynndi.jimmer.reactive.runtime.PostgresParameters;
import io.r2dbc.postgresql.codec.Json;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Result;
import io.r2dbc.spi.Row;
import io.r2dbc.spi.RowMetadata;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

/**
 * PostgreSQL R2DBC adapter. The caller owns the supplied connection and its transaction.
 * Use with {@link R2dbcReactiveExecutor} to preserve SQL NULL types.
 */
public final class R2dbcReactiveConnection implements ReactiveConnection {

    private final Connection connection;
    private final ContextView context;
    private final boolean transactionAllowed;

    public R2dbcReactiveConnection(Connection connection) {
        this(connection, Context.empty(), true);
    }

    /** Framework scopes can rule out a transaction even when auto-commit is disabled. */
    public R2dbcReactiveConnection(Connection connection, ContextView context, boolean transactionAllowed) {
        this.connection = Objects.requireNonNull(connection, "connection");
        this.context = Objects.requireNonNull(context, "context");
        this.transactionAllowed = transactionAllowed;
    }

    /** Recheck an explicit connection against the transaction of the current subscriber. */
    public R2dbcReactiveConnection withContext(ContextView context, Predicate<Connection> participates) {
        return new R2dbcReactiveConnection(connection, context, transactionAllowed && participates.test(connection));
    }

    /** Standalone use only. Framework-managed transactions supply their own connection manager. */
    public static ReactiveConnectionManager manager(ConnectionFactory factory) {
        Objects.requireNonNull(factory, "factory");
        return ReactiveConnectionManager.of(
                () -> Mono.from(factory.create()).map(R2dbcReactiveConnection::new).toFuture(),
                borrowed -> Mono.from(borrowed.connection.close()).toFuture());
    }

    @Override
    public @Nullable String databaseProductName() {
        var metadata = connection.getMetadata();
        return metadata != null ? metadata.getDatabaseProductName() : null;
    }

    @Override
    public boolean isTransactionActive() {
        return transactionAllowed && !connection.isAutoCommit();
    }

    @Override
    public CompletionStage<@Nullable Savepoint> createSavepoint() {
        return isTransactionActive() ? PostgresSavepoint.create(connection, context)
                : ReactiveConnection.super.createSavepoint();
    }

    @Override
    public @Nullable UniqueConstraintViolation uniqueConstraintViolation(Throwable error) {
        return PostgresErrors.uniqueViolation(error);
    }

    @Override
    public String renderSql(String sql, @Nullable List<Integer> variablePositions, int parameterCount) {
        return ParameterMarkers.POSTGRES.render(sql, variablePositions, parameterCount);
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args) {
        return rows(sql, args).contextWrite(context).toFuture();
    }

    @Override
    public CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<@Nullable Object>> batch) {
        if (batch.size() == 1) {
            return select(sql, batch.getFirst()).thenApply(List::of);
        }
        // Keep each RETURNING result with its tuple, even when ON CONFLICT returns no row.
        return Flux.fromIterable(batch)
                .concatMap(args -> rows(sql, args), 1)
                .collectList().contextWrite(context).toFuture();
    }

    private Mono<ReactiveResultSet> rows(String sql, List<@Nullable Object> args) {
        return execute(sql, args)
                .concatMap(result -> result.map(R2dbcReactiveConnection::snapshot), 1)
                .collectList().map(ReactiveResultSet::new);
    }

    @Override
    public CompletionStage<Integer> update(String sql, List<@Nullable Object> args) {
        return execute(sql, args)
                .concatMap(Result::getRowsUpdated, 1)
                .reduce(0, R2dbcReactiveConnection::addCount)
                .contextWrite(context).toFuture();
    }

    static int addCount(int total, long count) {
        return Math.addExact(total, Math.toIntExact(count));
    }

    private Flux<? extends Result> execute(String sql, List<@Nullable Object> args) {
        return Flux.defer(() -> {
            var statement = connection.createStatement(sql);
            for (int i = 0; i < args.size(); i++) {
                Object arg = args.get(i);
                Object value = arg instanceof Jsonb json ? Json.of((String) json.value()) : PostgresParameters.convert(arg);
                if (value != null) {
                    statement.bind(i, value);
                } else {
                    // Direct calls such as cache log writes rely on PostgreSQL inferring the column type.
                    statement.bindNull(i, Object.class);
                }
            }
            return statement.execute();
        });
    }

    // R2DBC rows expire when the mapping callback returns. Names need not be unique.
    private static ReactiveResultSet.Row snapshot(Row row, RowMetadata metadata) {
        var columns = metadata.getColumnMetadatas();
        Object[] values = new Object[columns.size()];
        for (int i = 0; i < values.length; i++) {
            // Decode JSON here, even if the driver is configured to retain attached buffers.
            Object value = switch (columns.get(i).getType().getName()) {
                case "JSON", "JSONB" -> row.get(i, String.class);
                default -> row.get(i);
            };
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
