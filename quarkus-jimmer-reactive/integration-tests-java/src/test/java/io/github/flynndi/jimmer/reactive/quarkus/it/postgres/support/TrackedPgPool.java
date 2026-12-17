package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.quarkus.reactive.datasource.PoolCreator;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextConnection;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextPool;
import io.vertx.core.Future;
import io.vertx.pgclient.PgBuilder;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;

/** Observe the PostgreSQL driver below Quarkus' transaction wrapper, including cache SQL outside ReactiveExecutor. */
public final class TrackedPgPool implements PoolCreator {
    public final List<String> statements = new CopyOnWriteArrayList<>();
    public final AtomicInteger borrows = new AtomicInteger();
    public final AtomicInteger closeRequests = new AtomicInteger();
    public final AtomicInteger releases = new AtomicInteger();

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
        return new TransactionalContextConnection(connection) {
            @Override
            public PreparedQuery<RowSet<Row>> preparedQuery(String sql) {
                statements.add(sql);
                return connection.preparedQuery(sql);
            }

            @Override
            public Future<Void> close() {
                closeRequests.incrementAndGet();
                return connection.close().onSuccess(ignored -> releases.incrementAndGet());
            }
        };
    }
}
