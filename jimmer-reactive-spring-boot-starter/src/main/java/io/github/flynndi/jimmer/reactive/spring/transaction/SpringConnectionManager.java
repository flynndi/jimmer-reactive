package io.github.flynndi.jimmer.reactive.spring.transaction;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Wrapped;
import org.jspecify.annotations.Nullable;
import org.springframework.core.Ordered;
import org.springframework.r2dbc.connection.ConnectionHolder;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.NoTransactionException;
import org.springframework.transaction.reactive.TransactionSynchronization;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import reactor.core.publisher.Mono;
import reactor.util.context.ContextView;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/** One subscriber's connection policy. Spring owns acquisition, release and transaction boundaries. */
public final class SpringConnectionManager implements ReactiveConnectionManager {

    private final DatabaseClient database;
    private final TransactionProbe transactions;
    private final ContextView context;
    private final @Nullable TransactionSynchronizationManager synchronization;

    private SpringConnectionManager(
            DatabaseClient database, TransactionProbe transactions, ContextView context,
            @Nullable TransactionSynchronizationManager synchronization
    ) {
        this.database = database;
        this.transactions = transactions;
        this.context = context;
        this.synchronization = synchronization;
    }

    /** Only the factory-level helpers are shared. Resolve the current transaction on each subscription. */
    public static Mono<SpringConnectionManager> forFactory(ConnectionFactory factory) {
        var database = DatabaseClient.create(factory);
        var transactions = new TransactionProbe(factory);
        return Mono.deferContextual(context -> TransactionSynchronizationManager.forCurrentTransaction()
                .map(manager -> new SpringConnectionManager(database, transactions, context, manager))
                .onErrorResume(NoTransactionException.class,
                        ex -> Mono.just(new SpringConnectionManager(database, transactions, context, null))));
    }

    @Override
    public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
        Mono<R> operation = database.<R>inConnection(connection -> Mono.fromCompletionStage(() ->
                work.apply(new R2dbcReactiveConnection(connection, context, participates(connection)))
        ));
        return submit(operation);
    }

    @Override
    public <R> CompletionStage<R> executeCancellable(
            @Nullable ReactiveConnection existing,
            BiFunction<ReactiveConnection, BooleanSupplier, CompletionStage<R>> work
    ) {
        if (existing instanceof R2dbcReactiveConnection db) {
            var scoped = db.withContext(context, this::participates);
            return ReactiveConnectionManager.super.executeCancellable(scoped, (connection, cancelled) ->
                    submit(Mono.fromCompletionStage(() -> work.apply(connection, cancelled))));
        }
        return ReactiveConnectionManager.super.executeCancellable(existing, work);
    }

    private <R> CompletionStage<R> submit(Mono<R> operation) {
        if (synchronization != null && synchronization.isSynchronizationActive()) {
            // The core cancels the outer result immediately. Wait for the actual driver work and
            // DatabaseClient cleanup before Spring rolls back or returns the connection to its pool.
            var pending = new PendingOperation();
            synchronization.registerSynchronization(pending);
            operation = operation.doFinally(signal -> pending.done.complete(null));
        }
        return operation.contextWrite(context).toFuture();
    }

    private boolean participates(Connection connection) {
        var factory = database.getConnectionFactory();
        if (synchronization == null || !synchronization.isActualTransactionActive() ||
                !(synchronization.getResource(factory) instanceof ConnectionHolder holder) ||
                !transactions.isActive(synchronization)) {
            return false;
        }
        // DatabaseClient adds one close-suppressing proxy around the exact holder connection.
        // Unwrapping further loses pool identity and the PostgreSQL driver can return null.
        var held = holder.getConnection();
        return connection == held || connection instanceof Wrapped<?> proxy && proxy.unwrap() == held;
    }

    // ConnectionHolder's transaction flag is protected. Use Spring's own participation check
    // without registering a second manager or starting a transaction.
    private static final class TransactionProbe extends R2dbcTransactionManager {
        TransactionProbe(ConnectionFactory factory) {
            super(factory);
        }

        boolean isActive(TransactionSynchronizationManager manager) {
            return isExistingTransaction(doGetTransaction(manager));
        }
    }

    private static final class PendingOperation implements TransactionSynchronization, Ordered {
        final CompletableFuture<Void> done = new CompletableFuture<>();

        @Override
        public int getOrder() {
            return HIGHEST_PRECEDENCE;
        }

        @Override
        public Mono<Void> beforeCompletion() {
            return Mono.fromFuture(done, true);
        }
    }
}
