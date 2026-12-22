package io.github.flynndi.jimmer.reactive.spring.transaction;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.jspecify.annotations.Nullable;
import org.springframework.core.Ordered;
import org.springframework.r2dbc.connection.ConnectionHolder;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.NoTransactionException;
import org.springframework.transaction.reactive.TransactionContext;
import org.springframework.transaction.reactive.TransactionContextManager;
import org.springframework.transaction.reactive.TransactionSynchronization;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Wrapped;
import reactor.core.publisher.Mono;
import reactor.util.context.ContextView;

/** One subscriber's connection policy. Spring owns acquisition, release and transaction boundaries. */
public final class SpringConnectionManager implements ReactiveConnectionManager {

    private final DatabaseClient database;
    private final TransactionProbe transactions;
    private final R2dbcDriver driver;
    private final ContextView context;
    private final @Nullable TransactionContext transaction;
    private final @Nullable TransactionSynchronizationManager synchronization;

    private SpringConnectionManager(
            DatabaseClient database, TransactionProbe transactions, R2dbcDriver driver, ContextView context,
            @Nullable TransactionContext transaction) {
        this.database = database;
        this.driver = driver;
        this.transactions = transactions;
        this.context = context;
        this.transaction = transaction;
        synchronization = transaction == null ? null : new TransactionSynchronizationManager(transaction);
    }

    /** Only the factory-level helpers are shared. Resolve the current transaction on each subscription. */
    public static Mono<SpringConnectionManager> forFactory(ConnectionFactory factory) {
        var database = DatabaseClient.create(factory);
        var transactions = new TransactionProbe(factory);
        var driver = R2dbcDriver.from(factory);
        return Mono.deferContextual(context -> TransactionContextManager.currentContext()
                .map(tx -> new SpringConnectionManager(database, transactions, driver, context, tx))
                .onErrorResume(NoTransactionException.class,
                        ex -> Mono.just(new SpringConnectionManager(database, transactions, driver, context, null))));
    }

    /** Source required by Spring's reactive transactional event listeners. */
    public @Nullable TransactionContext transactionContext() {
        return transaction;
    }

    @Override
    public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
        Mono<R> operation = database.<R> inConnection(connection -> Mono.fromCompletionStage(
                () -> work.apply(new R2dbcReactiveConnection(connection, driver, context, participates(connection)))));
        return submit(operation);
    }

    @Override
    public <R> CompletionStage<R> executeCancellable(
            @Nullable ReactiveConnection existing,
            BiFunction<ReactiveConnection, BooleanSupplier, CompletionStage<R>> work) {
        if (existing instanceof R2dbcReactiveConnection db) {
            var scoped = db.withContext(context, this::participates);
            return ReactiveConnectionManager.super.executeCancellable(scoped,
                    (connection, cancelled) -> submit(Mono.fromCompletionStage(() -> work.apply(connection, cancelled))));
        }
        return ReactiveConnectionManager.super.executeCancellable(
                existing == null ? null : new UnverifiedConnection(existing), work);
    }

    // An arbitrary connection cannot prove participation in Spring's transaction. Keep its
    // driver operations available, but never use its local transaction flag or savepoints.
    private record UnverifiedConnection(ReactiveConnection delegate) implements ReactiveConnection {
        @Override
        public void validateDialect(Dialect dialect) {
            delegate.validateDialect(dialect);
        }

        @Override
        public @Nullable String databaseProductName() {
            return delegate.databaseProductName();
        }

        @Override
        public boolean isTransactionActive() {
            return false;
        }

        @Override
        public CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args) {
            return delegate.select(sql, args);
        }

        @Override
        public CompletionStage<Integer> update(String sql, List<@Nullable Object> args) {
            return delegate.update(sql, args);
        }

        @Override
        public boolean supportsGeneratedKeys() {
            return delegate.supportsGeneratedKeys();
        }

        @Override
        public boolean supportsBatchReturning() {
            return delegate.supportsBatchReturning();
        }

        @Override
        public CompletionStage<Object> insertReturningKey(String sql, List<@Nullable Object> args, String column) {
            return delegate.insertReturningKey(sql, args, column);
        }

        @Override
        public CompletionStage<List<ReactiveResultSet>> selectBatch(String sql, List<List<@Nullable Object>> rows) {
            return delegate.selectBatch(sql, rows);
        }

        @Override
        public String renderSql(String sql, List<Integer> positions, int count) {
            return delegate.renderSql(sql, positions, count);
        }

        @Override
        public @Nullable UniqueConstraintViolation uniqueConstraintViolation(Throwable failure) {
            return delegate.uniqueConstraintViolation(failure);
        }
    }

    private <R> CompletionStage<R> submit(Mono<R> operation) {
        var pending = pendingOperation();
        if (pending != null) {
            pending.start();
            operation = operation.doFinally(signal -> pending.finish());
        }
        return operation.contextWrite(context).toFuture();
    }

    // Managers are per subscription. Spring suspends and restores the transaction's
    // synchronizations together, so REQUIRES_NEW gets an independent counter.
    private @Nullable PendingOperation pendingOperation() {
        if (transaction == null || synchronization == null)
            return null;
        synchronized (transaction) {
            var current = transaction.getSynchronizations();
            if (current == null)
                return null;
            for (var entry : current) {
                if (entry instanceof PendingOperation pending)
                    return pending;
            }
            var pending = new PendingOperation();
            synchronization.registerSynchronization(pending);
            return pending;
        }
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
        private int active;
        private @Nullable CompletableFuture<Void> idle;

        synchronized void start() {
            if (idle != null)
                throw new IllegalStateException("The Spring transaction is completing");
            active++;
        }

        void finish() {
            CompletableFuture<Void> waiting;
            synchronized (this) {
                waiting = --active == 0 ? idle : null;
            }
            // Completing the future can resume Spring's transaction callbacks inline.
            if (waiting != null)
                waiting.complete(null);
        }

        @Override
        public int getOrder() {
            return HIGHEST_PRECEDENCE;
        }

        @Override
        public synchronized Mono<Void> beforeCompletion() {
            // Cancellation of an outer result does not finish the driver or DatabaseClient cleanup.
            if (idle == null)
                idle = active == 0 ? CompletableFuture.completedFuture(null) : new CompletableFuture<>();
            return Mono.fromFuture(idle, true);
        }
    }
}
