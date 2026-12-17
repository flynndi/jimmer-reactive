package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.cache;

import static io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator.TABLE_NAME;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.annotation.Priority;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.TrackedPgPool;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Tuple;

@QuarkusTest
@TestProfile(ConcurrentCacheFlushTest.TwoConnections.class)
class ConcurrentCacheFlushTest {

    public static class TwoConnections implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            // Both sessions must see the same log, isolated from any existing invalidations.
            return Map.of("quarkus.datasource.<default>.reactive.max-size", "2",
                    "quarkus.jimmer-reactive.<default>.default-schema",
                    "jr_tc_" + UUID.randomUUID().toString().replace("-", ""),
                    "quarkus.jimmer-reactive.<default>.transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.<default>.transaction-cache.batch-size", "1",
                    "quarkus.jimmer-reactive.<default>.transaction-cache.flush-interval", "50ms");
        }

        @Produces
        @Singleton
        TrackedPgPool tracking() {
            return new TrackedPgPool();
        }

        @Singleton
        static class Deliveries implements ReactiveCacheInvalidator {
            @Inject
            @ConfigProperty(name = "quarkus.jimmer-reactive.<default>.default-schema")
            String schema;
            final AtomicInteger retries = new AtomicInteger();
            final CompletableFuture<Void> timerStarted = new CompletableFuture<>();
            final CompletableFuture<Void> manualStarted = new CompletableFuture<>();
            final CompletableFuture<Void> timer = new CompletableFuture<>();
            final CompletableFuture<Void> manual = new CompletableFuture<>();

            void before(@Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE - 1) StartupEvent event, Pool pool) {
                pool.query("create schema " + schema).execute().await();
            }

            void after(@Observes @Priority(Interceptor.Priority.LIBRARY_AFTER) ShutdownEvent event, Pool pool) {
                pool.query("drop table " + schema + "." + TABLE_NAME + "; drop schema " + schema).execute().await();
            }

            @Override
            public CompletionStage<Void> invalidateAll() {
                if (timerStarted.complete(null))
                    return timer;
                if (manualStarted.complete(null))
                    return manual;
                retries.incrementAndGet();
                return CompletableFuture.completedFuture(null);
            }
        }
    }

    @Inject
    ReactiveCacheFlusher flusher;
    @Inject
    Pool pool;
    @Inject
    TwoConnections.Deliveries deliveries;
    @Inject
    TrackedPgPool trace;

    @Test
    void timerSkipsLockedRowUntilCancelledManualDeliveryRollsBack() throws Exception {
        String table = deliveries.schema + "." + TABLE_NAME;
        var rows = await(pool.preparedQuery("insert into " + table +
                " (data_source) values ($1), ($1) returning id")
                .execute(Tuple.of(flusher.operator().getDataSource())).toCompletionStage());
        var ids = rows.iterator();
        long second = Math.max(ids.next().getLong(0), ids.next().getLong(0));
        var pending = pool.query("select id from " + table);
        try {
            // Hold the timer on the first row so the manual call deterministically gets the second.
            await(deliveries.timerStarted);
            var waiter = flusher.flush().subscribeAsCompletionStage();
            await(deliveries.manualStarted);
            assertTrue(waiter.cancel(false));
            int released = trace.releases.get();
            assertEquals(2, trace.borrows.get() - released);
            deliveries.timer.complete(null);
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                // The timer must finish a second claim while the manual delivery is still pending.
                while (trace.releases.get() < released + 2)
                    Thread.sleep(10);
            });
            var remaining = await(pending.execute().toCompletionStage());
            assertEquals(1, remaining.size());
            assertEquals(second, remaining.iterator().next().getLong(0));
            assertEquals(0, deliveries.retries.get());
            assertEquals(1, acknowledgements(table));

            deliveries.manual.completeExceptionally(new IllegalStateException("Cache offline"));
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                while (await(pending.execute().toCompletionStage()).size() != 0)
                    Thread.sleep(10);
            });
            assertEquals(1, deliveries.retries.get());
            assertEquals(2, acknowledgements(table));
        } finally {
            deliveries.timer.complete(null);
            deliveries.manual.complete(null);
        }
    }

    private long acknowledgements(String table) {
        return trace.statements.stream().filter(sql -> sql.startsWith("delete from " + table)).count();
    }
}
