package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import static io.quarkus.reactive.transaction.runtime.TransactionalInterceptorBase.TRANSACTIONAL_METHOD_KEY;

import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextPool;
import io.smallrye.common.vertx.ContextLocals;
import io.smallrye.common.vertx.VertxContext;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;

/** Route a Jimmer client to its named pool while Quarkus owns the connection and transaction. */
final class JimmerTransactionalPool extends TransactionalContextPool {
    private static final String OWNER_KEY = JimmerTransactionalPool.class.getName();
    private final Pool pool;
    private final String dataSource;

    JimmerTransactionalPool(Pool pool, String dataSource) {
        // Quarkus wraps the borrowed connection and closes its delegate on outer Uni cancellation.
        super(new TransactionalContextPool(pool) {
            @Override
            public Future<SqlConnection> getConnection() {
                return pool.getConnection().map(JimmerTransactionalConnection::new);
            }
        });
        this.pool = pool;
        this.dataSource = dataSource;
    }

    @Override
    public Future<SqlConnection> getConnection() {
        Context context = Vertx.currentContext();
        if (context == null || !VertxContext.isDuplicatedContext(context) ||
                !ContextLocals.get(context, TRANSACTIONAL_METHOD_KEY, false)) {
            return pool.getConnection();
        }
        // Quarkus 4.0.1 stores a single connection holder per context, shared by all pools.
        synchronized (context) {
            var current = getCurrentConnectionFromVertxContext();
            if (current == null) {
                var borrowed = super.getConnection();
                ContextLocals.put(context, OWNER_KEY, new Owner(dataSource, getCurrentConnectionFromVertxContext()));
                return borrowed;
            }
            Owner owner = ContextLocals.get(context, OWNER_KEY, null);
            if (owner == null || owner.connection() != current) {
                return Future.failedFuture(new IllegalStateException(
                        "Cannot verify the transactional connection belongs to Jimmer data source '" + dataSource + "'"));
            }
            if (!dataSource.equals(owner.dataSource())) {
                return Future.failedFuture(new IllegalStateException("Cannot use Jimmer data source '" + dataSource +
                        "' in the transaction for data source '" + owner.dataSource() + "'"));
            }
            return super.getConnection();
        }
    }

    static void clearDataSource(Context context) {
        ContextLocals.remove(context, OWNER_KEY);
    }

    private record Owner(String dataSource, Future<? extends SqlConnection> connection) {
    }
}
