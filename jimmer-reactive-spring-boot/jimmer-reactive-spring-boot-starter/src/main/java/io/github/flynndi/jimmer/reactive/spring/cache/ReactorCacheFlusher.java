package io.github.flynndi.jimmer.reactive.spring.cache;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.spring.transaction.SpringConnectionManager;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/** One independent Spring transaction per batch, including manual flushes. */
public final class ReactorCacheFlusher implements SmartInitializingSingleton, DisposableBean {

    private final ReactiveTransactionCacheOperator operator;
    private final TransactionalOperator transactions;
    private final Mono<SpringConnectionManager> connections;
    private final Duration interval;
    private Disposable timer;
    private CompletableFuture<Integer> pending;
    private boolean closed;

    public ReactorCacheFlusher(
            R2dbcTransactionManager manager, ReactiveTransactionCacheOperator operator, Duration interval) {
        this.operator = operator;
        this.interval = interval;
        this.connections = SpringConnectionManager.forFactory(manager.getConnectionFactory());
        var definition = new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.transactions = TransactionalOperator.create(manager, definition);
    }

    @Override
    public void afterSingletonsInstantiated() {
        // Complete DDL on the startup thread before accepting requests.
        inTransaction(operator::initialize).block();
        schedule();
    }

    private <T> Mono<T> inTransaction(Function<ReactiveConnection, CompletionStage<T>> work) {
        return transactions.transactional(connections.flatMap(manager -> Mono.fromCompletionStage(manager.execute(work))));
    }

    /** Concurrent subscribers share the active batch. Cancellation cannot release an in-flight delivery's locks. */
    public Mono<Integer> flush() {
        return Mono.defer(() -> {
            synchronized (this) {
                if (closed)
                    return Mono.error(new IllegalStateException("Cache flusher has stopped"));
                if (pending == null || pending.isDone()) {
                    // The batch outlives its subscribers. Never suspend a caller's transaction in their shared context.
                    pending = inTransaction(operator::flush).toFuture();
                }
                return Mono.fromFuture(pending, true);
            }
        });
    }

    private synchronized void schedule() {
        if (closed)
            return;
        timer = Schedulers.parallel().schedule(() -> flush().subscribe(
                count -> schedule(),
                failure -> {
                    LoggerFactory.getLogger(ReactorCacheFlusher.class)
                            .warn("Failed to flush Jimmer cache invalidations, will retry", failure);
                    schedule();
                }), interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void destroy() {
        CompletableFuture<Integer> batch;
        synchronized (this) {
            closed = true;
            if (timer != null)
                timer.dispose();
            batch = pending;
        }
        // Wait only on the lifecycle thread, outside the lock needed by the completion callback.
        if (batch != null)
            batch.handle((count, failure) -> null).join();
    }
}
