package io.github.flynndi.jimmer.reactive.quarkus.runtime.cache;

import org.jboss.logging.Logger;

import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.cache.TransactionCacheTargets;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerDataSourceRuntimeConfig;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

/** Drains committed invalidations using this data source's pool outside the business transaction. */
public final class ReactiveCacheFlusherImpl implements ReactiveCacheFlusher {
    private static final Logger LOG = Logger.getLogger(ReactiveCacheFlusherImpl.class);
    private final String name;
    private final Vertx vertx;
    private final Pool pool;
    private final ReactiveTransactionCacheOperator operator;
    private final TransactionCacheTargets targets;
    private final long interval;
    private long timer;
    private boolean stopped;

    ReactiveCacheFlusherImpl(String name, DatabaseProduct product, Vertx vertx, Pool pool, JimmerDataSourceRuntimeConfig config,
            TransactionCacheTargets targets) {
        this.name = name;
        this.vertx = vertx;
        this.pool = pool;
        this.targets = targets;
        this.operator = new ReactiveTransactionCacheOperator(product, name, config.defaultSchema().orElse(null),
                config.transactionCache().batchSize(), targets, null);
        this.interval = config.transactionCache().flushInterval().toMillis();
    }

    @Override
    public ReactiveTransactionCacheOperator operator() {
        return operator;
    }

    void validate() {
        if (targets.isEmpty()) {
            throw new ConfigurationException("Expected a ReactiveCacheFactory supplying caches or a " +
                    "ReactiveCacheInvalidator for Jimmer data source '" + name + "'");
        }
    }

    Future<Void> verify() {
        return pool.withTransaction(c -> Future.fromCompletionStage(operator.verify(new VertxReactiveConnection(c))));
    }

    Future<Void> start() {
        return pool.withTransaction(c -> Future.fromCompletionStage(operator.initialize(new VertxReactiveConnection(c))))
                .onSuccess(ignored -> schedule());
    }

    private synchronized void schedule() {
        if (!stopped) {
            timer = vertx.setTimer(interval, ignored -> flushTransaction().onComplete(result -> {
                if (result.failed()) {
                    LOG.warnf(result.cause(), "Failed to flush Jimmer cache invalidations for '%s'; will retry", name);
                }
                schedule();
            }));
        }
    }

    @Override
    public Uni<Integer> flush() {
        return Uni.createFrom().completionStage(() -> flushTransaction().toCompletionStage());
    }

    private Future<Integer> flushTransaction() {
        return pool.withTransaction(c -> Future.fromCompletionStage(operator.flush(new VertxReactiveConnection(c))));
    }

    synchronized void stop() {
        stopped = true;
        vertx.cancelTimer(timer);
    }
}
