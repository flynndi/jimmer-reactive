package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import io.vertx.sqlclient.spi.Driver;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/** Adapts a Vert.x connection without taking ownership of it or its transaction. */
public final class VertxReactiveConnection implements ReactiveConnection {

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
                borrowed -> borrowed.connection.close().toCompletionStage()
        );
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args) {
        return connection.preparedQuery(sql).execute(Tuple.from(args)).map(rows -> {
            var result = new ArrayList<ReactiveResultSet.Row>(rows.size());
            for (var row : rows) {
                result.add(row::getValue);
            }
            return new ReactiveResultSet(result);
        }).toCompletionStage();
    }

    @Override
    public String renderSql(String sql, List<Integer> variablePositions, int parameterCount) {
        if (markers != null) {
            return markers.render(sql, variablePositions, parameterCount);
        }
        // Keep metadata access inside the managed operation, after acquisition has succeeded.
        var meta = connection.databaseMetadata();
        return meta != null && "PostgreSQL".equalsIgnoreCase(meta.productName())
                ? ParameterMarkers.POSTGRES.render(sql, variablePositions, parameterCount)
                : Objects.requireNonNull(sql, "sql");
    }

    /** Reflects transactions started through the Vert.x API on this connection. */
    @Override
    public boolean isTransactionActive() {
        return connection.transaction() != null;
    }
}
