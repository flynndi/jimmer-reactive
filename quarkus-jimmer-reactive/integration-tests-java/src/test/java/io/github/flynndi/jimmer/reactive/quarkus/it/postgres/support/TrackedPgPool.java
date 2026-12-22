package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.quarkus.reactive.datasource.PoolCreator;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextConnection;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextPool;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.pgclient.PgBuilder;
import io.vertx.sqlclient.Cursor;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;

/** Observe the PostgreSQL driver below Quarkus' transaction wrapper, including cache SQL outside ReactiveExecutor. */
public final class TrackedPgPool implements PoolCreator {
    public final List<String> statements = new CopyOnWriteArrayList<>();
    public final AtomicInteger borrows = new AtomicInteger();
    public final AtomicInteger closeRequests = new AtomicInteger();
    public final AtomicInteger releases = new AtomicInteger();
    public final List<String> events = new CopyOnWriteArrayList<>();
    public volatile CompletableFuture<Void> statementClosed;
    public volatile String streamSql;

    @Override
    public Pool create(Input input) {
        var pool = PgBuilder.pool().using(input.vertx()).with(input.poolOptions())
                .connectingTo(input.dynamicConnectOptionsList()).build();
        return new TransactionalContextPool(pool) {
            @Override
            public Future<SqlConnection> getConnection() {
                // The outer JimmerTransactionalPool owns enlistment. Decorate only the physical borrow here.
                return pool.getConnection().map(TrackedPgPool.this::track);
            }
        };
    }

    private SqlConnection track(SqlConnection connection) {
        borrows.incrementAndGet();
        events.add("borrow");
        return new TransactionalContextConnection(connection) {
            @Override
            public Future<Transaction> begin() {
                return connection.begin().onSuccess(
                        tx -> tx.completion().onComplete(result -> events.add(result.succeeded() ? "commit" : "rollback")));
            }

            @Override
            public Future<PreparedStatement> prepare(String sql) {
                statementClosed = new CompletableFuture<>();
                streamSql = sql;
                var owner = Vertx.currentContext();
                return connection.prepare(sql).map(statement -> observe(PreparedStatement.class, statement, owner));
            }

            @Override
            public PreparedQuery<RowSet<Row>> preparedQuery(String sql) {
                statements.add(sql);
                return connection.preparedQuery(sql);
            }

            @Override
            public Future<Void> close() {
                closeRequests.incrementAndGet();
                events.add("close");
                return connection.close().onSuccess(ignored -> {
                    releases.incrementAndGet();
                    events.add("release");
                });
            }
        };
    }

    // Observe calls to the real cursor, including the close acknowledgements.
    private <T> T observe(Class<T> type, T delegate, Context owner) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
            if (Vertx.currentContext() != owner)
                events.add("wrong context");
            if (method.getName().equals("read"))
                events.add("read " + args[0]);
            var result = method.invoke(delegate, args);
            if (result instanceof Cursor cursor)
                return observe(Cursor.class, cursor, owner);
            if (result instanceof Future<?> future && method.getName().equals("close")) {
                future.onSuccess(ignored -> {
                    if (delegate instanceof Cursor) {
                        events.add("cursor closed");
                    } else {
                        events.add("statement closed");
                        statementClosed.complete(null);
                    }
                });
            }
            return result;
        }));
    }
}
