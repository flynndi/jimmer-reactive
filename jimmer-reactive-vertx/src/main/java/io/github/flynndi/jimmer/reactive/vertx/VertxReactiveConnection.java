package io.github.flynndi.jimmer.reactive.vertx;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.github.flynndi.jimmer.reactive.runtime.ParameterMarkers;
import io.github.flynndi.jimmer.reactive.runtime.PostgresParameters;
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

    private static final String INTEGRITY_CONSTRAINT_VIOLATION_CLASS = "23";

    private final SqlConnection connection;

    private final @Nullable ParameterMarkers markers;

    public VertxReactiveConnection(SqlConnection connection) {
        this(connection, null);
    }

    /** An explicit driver determines the placeholder syntax even if the connection hides its metadata. */
    public VertxReactiveConnection(SqlConnection connection, @Nullable Driver<?> driver) {
        this.connection = Objects.requireNonNull(connection, "connection");
        // Jimmer binds a new value for every occurrence, so the two zero-based indices match.
        this.markers = driver != null ? (sql, index) -> driver.appendQueryPlaceholder(sql, index, index) : null;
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
                if (value instanceof Numeric numeric)
                    return numeric.isNaN() ? Double.NaN : numeric.bigDecimalValue();
                return value;
            });
        }
        return new ReactiveResultSet(result);
    }

    @Override
    public CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<@Nullable Object>> bindings) {
        var tuples = bindings.stream().map(VertxReactiveConnection::tuple).toList();
        return connection.preparedQuery(sql).executeBatch(tuples).map(first -> {
            List<ReactiveResultSet> result = new ArrayList<>(tuples.size());
            for (var current = first; current != null; current = current.next()) {
                result.add(rows(current));
            }
            return result;
        }).toCompletionStage();
    }

    @Override
    public CompletionStage<Integer> update(String sql, List<@Nullable Object> args) {
        return connection.preparedQuery(sql).execute(tuple(args)).map(rows -> rows.rowCount()).toCompletionStage();
    }

    static Tuple tuple(List<@Nullable Object> args) {
        Tuple tuple = Tuple.tuple();
        for (Object arg : args) {
            tuple.addValue(PostgresParameters.convert(arg));
        }
        return tuple;
    }

    @Override
    public @Nullable String databaseProductName() {
        var meta = connection.databaseMetadata();
        return meta != null ? meta.productName() : null;
    }

    @Override
    public String renderSql(String sql, List<Integer> variablePositions, int parameterCount) {
        if (markers != null) {
            return markers.render(sql, variablePositions, parameterCount);
        }
        // Keep metadata access inside the managed operation, after acquisition has succeeded.
        return PostgresDialect.isPostgres(databaseProductName())
                ? ParameterMarkers.POSTGRES.render(sql, variablePositions, parameterCount)
                : Objects.requireNonNull(sql, "sql");
    }

    @Override
    public CompletionStage<@Nullable Savepoint> createSavepoint() {
        if (isTransactionActive() && PostgresDialect.isPostgres(databaseProductName())) {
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
        // Only link the optional PostgreSQL adapter for exceptions from that driver.
        for (Class<?> type = db.getClass(); type != DatabaseException.class; type = type.getSuperclass()) {
            if (type.getName().equals("io.vertx.pgclient.PgException")) {
                return PostgresErrors.uniqueViolation(db);
            }
        }
        return null;
    }

    /** Reflects transactions started through the Vert.x API on this connection. */
    @Override
    public boolean isTransactionActive() {
        return connection.transaction() != null;
    }
}
