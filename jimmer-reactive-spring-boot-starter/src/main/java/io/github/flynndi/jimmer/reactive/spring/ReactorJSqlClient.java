package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.spring.transaction.SpringConnectionManager;
import io.r2dbc.spi.ConnectionFactory;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Cold Jimmer operations that participate in the subscriber's Spring R2DBC transaction. */
public final class ReactorJSqlClient {

    private final Mono<SpringConnectionManager> managers;
    private final ReactiveJSqlClientImplementor client;
    private final boolean canVerifyTransaction;

    private ReactorJSqlClient(
            Mono<SpringConnectionManager> managers, ReactiveJSqlClient client, boolean canVerifyTransaction
    ) {
        this.managers = managers;
        this.canVerifyTransaction = canVerifyTransaction;
        if (!(client instanceof ReactiveJSqlClientImplementor implementor)) {
            throw new IllegalArgumentException("Expected a client built by ReactiveJSqlClient.newBuilder()");
        }
        this.client = implementor;
    }

    /** Reuse a configured Jimmer client. All managed operations must route through the same Spring factory. */
    public static ReactorJSqlClient create(ConnectionFactory factory, ReactiveJSqlClient client) {
        var sql = new ReactorJSqlClient(SpringConnectionManager.forFactory(factory), client, true);
        if (sql.client.getSlaveConnectionManager() != null) {
            throw new IllegalArgumentException("A slave connection manager would bypass the Spring transaction");
        }
        return sql;
    }

    <R> Mono<R> execute(Function<ReactiveJSqlClient, CompletionStage<R>> operation) {
        return managers.flatMap(manager ->
                Mono.fromCompletionStage(() -> operation.apply(client.withConnectionManager(manager))));
    }

    public <E> Mono<E> findById(Class<E> type, Object id) {
        return execute(sql -> sql.findById(type, id));
    }

    public <E> Mono<E> findById(Fetcher<E> fetcher, Object id) {
        return execute(sql -> sql.findById(fetcher, id));
    }

    public <E> Mono<E> findOneById(Class<E> type, Object id) {
        return execute(sql -> sql.findOneById(type, id));
    }

    public <E> Mono<E> findOneById(Fetcher<E> fetcher, Object id) {
        return execute(sql -> sql.findOneById(fetcher, id));
    }

    public <E> Mono<SimpleSaveResult<E>> save(E entity) {
        if (!canVerifyTransaction && client.isMutationTransactionRequired()) {
            return Mono.error(new IllegalStateException("Cannot verify an active transaction on a non-R2DBC connection"));
        }
        return execute(sql -> sql.save(entity));
    }

    /** The caller retains ownership of the supplied connection and transaction. */
    public <R> Mono<R> withConnection(ReactiveConnection connection, Function<ReactorJSqlClient, Mono<R>> work) {
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(work, "work");
        return Mono.deferContextual(context -> {
            var cancellation = new CompletableFuture<Void>();
            return Mono.fromCompletionStage(() -> client.withConnection(connection, bound -> {
                var scoped = new ReactorJSqlClient(managers, bound, connection instanceof R2dbcReactiveConnection);
                var callback = work.apply(scoped).contextWrite(context).toFuture();
                cancellation.thenRun(() -> callback.cancel(false));
                return callback;
            })).doOnCancel(() -> cancellation.complete(null));
        });
    }
}
