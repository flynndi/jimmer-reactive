package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/** Adapts a Vert.x connection without taking ownership of it or its transaction. */
public final class VertxReactiveConnection implements ReactiveConnection {

    private final SqlConnection connection;

    public VertxReactiveConnection(SqlConnection connection) {
        this.connection = Objects.requireNonNull(connection, "connection");
    }

    /** Borrows a connection for each operation. The application retains ownership of the pool. */
    public static ReactiveConnectionManager manager(Pool pool) {
        Objects.requireNonNull(pool, "pool");
        return ReactiveConnectionManager.of(
                () -> pool.getConnection().map(VertxReactiveConnection::new).toCompletionStage(),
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

    /** Reflects transactions started through the Vert.x API on this connection. */
    @Override
    public boolean isTransactionActive() {
        return connection.transaction() != null;
    }
}
