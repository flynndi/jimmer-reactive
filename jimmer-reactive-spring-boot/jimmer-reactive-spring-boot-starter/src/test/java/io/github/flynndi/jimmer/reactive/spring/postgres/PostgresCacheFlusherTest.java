package io.github.flynndi.jimmer.reactive.spring.postgres;

import static io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator.TABLE_NAME;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport;
import io.github.flynndi.jimmer.reactive.spring.cache.ReactorCacheFlusher;
import reactor.core.publisher.Mono;

class PostgresCacheFlusherTest extends PostgresTestSupport {

    @Test
    void cancellationKeepsTheBatchLockedUntilFailedDeliveryRollsBack() {
        var started = new CompletableFuture<Void>();
        var delivery = new CompletableFuture<Void>();
        var failure = new IllegalStateException("unavailable");
        var attempts = new AtomicInteger();
        var operator = new ReactiveTransactionCacheOperator(null, 1, () -> {
            if (attempts.incrementAndGet() != 1)
                return CompletableFuture.completedFuture(null);
            started.complete(null);
            return delivery;
        });
        try (var trace = new PostgresCacheTrace(factory)) {
            var interval = Duration.ofHours(1);
            var consumer = new ReactorCacheFlusher(new R2dbcTransactionManager(trace.pool), operator, interval);
            var competitor = new ReactorCacheFlusher(new R2dbcTransactionManager(factory), operator, interval);
            consumer.afterSingletonsInstantiated();
            try {
                await(db.sql("insert into " + TABLE_NAME + " (data_source) values ($1)")
                        .bind(0, operator.getDataSource()).then());
                var size = db.sql("select count(*) from " + TABLE_NAME).mapValue(Long.class).one();
                trace.reset();
                var waiter = consumer.flush().toFuture();
                await(Mono.fromFuture(started));
                var joined = consumer.flush().toFuture();
                assertTrue(waiter.cancel(false));
                assertEquals(0, await(competitor.flush()));
                assertFalse(joined.isDone());
                trace.assertReleases(0);

                delivery.completeExceptionally(failure);
                assertSame(failure, assertThrows(IllegalStateException.class, () -> await(Mono.fromFuture(joined))));
                trace.assertRollbacks(1);
                trace.assertReleases(1);
                assertTrue(trace.logWrites().isEmpty());
                assertEquals(1L, await(size));

                assertEquals(1, await(consumer.flush()));
                trace.assertReleases(2);
                var writes = trace.logWrites();
                assertEquals(1, writes.size(), writes::toString);
                assertTrue(writes.getFirst().contains("delete from " + TABLE_NAME), writes::toString);
                assertEquals(0L, await(size));
                assertEquals(2, attempts.get());
            } finally {
                delivery.complete(null);
                consumer.destroy();
                competitor.destroy();
            }
        }
    }

    @Test
    void timerRetriesAndShutdownWaitsForTheSharedBatch() throws Exception {
        var attempts = new AtomicInteger();
        var retry = new CountDownLatch(1);
        var overlap = new CountDownLatch(1);
        var stopping = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        ReactiveCacheInvalidator sink = () -> {
            switch (attempts.incrementAndGet()) {
                case 1 -> {
                    return CompletableFuture.failedFuture(new IllegalStateException("unavailable"));
                }
                case 2 -> retry.countDown();
                default -> overlap.countDown();
            }
            return release;
        };
        try (var context = SpringClientTestSupport.context(factory, ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            ctx.registerBean(R2dbcTransactionManager.class, () -> new R2dbcTransactionManager(factory));
            ctx.registerBean(ReactiveCacheInvalidator.class, () -> sink);
            ctx.addApplicationListener(event -> {
                if (event instanceof ContextClosedEvent)
                    stopping.countDown();
            });
        }, "transaction-cache.enabled", "true", "transaction-cache.batch-size", "1",
                "transaction-cache.flush-interval", "20ms")) {
            var sql = context.getBean(ReactorJSqlClient.class);
            var flush = context.getBean(ReactorCacheFlusher.class).flush();
            CompletableFuture<Integer> joined;
            CompletableFuture<Void> closing;
            try {
                // The second row is unlocked, so overlapping consumers could take it with SKIP LOCKED.
                await(tx.transactional(sql.save(user(1)).then(sql.save(user(2)))));
                assertTrue(retry.await(10, TimeUnit.SECONDS));
                joined = flush.toFuture();
                assertTrue(flush.toFuture().cancel(false));
                assertFalse(overlap.await(200, TimeUnit.MILLISECONDS));
                assertFalse(joined.isDone());

                closing = CompletableFuture.runAsync(context::close);
                assertTrue(stopping.await(10, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> closing.get(200, TimeUnit.MILLISECONDS));
            } finally {
                release.complete(null);
            }
            assertEquals(1, joined.get(10, TimeUnit.SECONDS));
            closing.get(10, TimeUnit.SECONDS);
            assertThrows(IllegalStateException.class, () -> await(flush));
            assertEquals(2, attempts.get());
            assertEquals(1L, await(db.sql("select count(*) from " + TABLE_NAME).mapValue(Long.class).one()));
        }
    }
}
