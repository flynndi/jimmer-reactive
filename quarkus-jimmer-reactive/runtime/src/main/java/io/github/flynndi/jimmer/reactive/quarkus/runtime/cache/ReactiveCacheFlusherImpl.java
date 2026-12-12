package io.github.flynndi.jimmer.reactive.quarkus.runtime.cache;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerDataSourceRuntimeConfig;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.InstanceHandle;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.jboss.logging.Logger;
import org.jspecify.annotations.Nullable;

import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Drains committed invalidations using this data source's pool outside the business transaction. */
public final class ReactiveCacheFlusherImpl implements ReactiveCacheFlusher {
    private static final Logger LOG = Logger.getLogger(ReactiveCacheFlusherImpl.class);
    private final String name;
    private final Vertx vertx;
    private final Pool pool;
    private final ReactiveTransactionCacheOperator operator;
    private final Targets targets;
    private final long interval;
    private long timer;
    private boolean stopped;

    ReactiveCacheFlusherImpl(String name, Vertx vertx, Pool pool, JimmerDataSourceRuntimeConfig config, Targets targets) {
        this.name = name;
        this.vertx = vertx;
        this.pool = pool;
        this.targets = targets;
        this.operator = new ReactiveTransactionCacheOperator(name, config.defaultSchema().orElse(null),
                config.transactionCache().batchSize(), targets);
        this.interval = config.transactionCache().flushInterval().toMillis();
    }

    @Override
    public ReactiveTransactionCacheOperator operator() {
        return operator;
    }

    Future<Void> start() {
        if (targets.client().get().getCaches().isEmpty() && targets.sink() == null) {
            throw new ConfigurationException("Expected a ReactiveCacheFactory supplying caches or a " +
                    "ReactiveCacheInvalidator for Jimmer data source '" + name + "'");
        }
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

    // Acknowledge a log record only after both the client's caches and any application sink have succeeded.
    record Targets(InjectableInstance<ReactiveJSqlClient> client, @Nullable InstanceHandle<ReactiveCacheInvalidator> sink)
            implements ReactiveCacheInvalidator {

        @Override
        public CompletionStage<Void> invalidateAll() {
            return deliver(ReactiveCacheInvalidator::invalidateAll);
        }

        @Override
        public CompletionStage<Void> invalidateKeys(
                ImmutableType owner, @Nullable ImmutableProp property, Set<?> keys, @Nullable String reason) {
            return deliver(target -> target.invalidateKeys(owner, property, keys, reason));
        }

        private CompletionStage<Void> deliver(Function<ReactiveCacheInvalidator, CompletionStage<Void>> invalidate) {
            var cleared = invalidate.apply(client.get().getCaches());
            return sink == null ? cleared : cleared.thenCompose(ignored -> invalidate.apply(sink.get()));
        }
    }

    synchronized void stop() {
        stopped = true;
        vertx.cancelTimer(timer);
    }
}
