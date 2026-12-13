package io.github.flynndi.jimmer.reactive.spring;

import static io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator.TABLE_NAME;
import static org.junit.jupiter.api.Assertions.*;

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
import io.github.flynndi.jimmer.reactive.spring.cache.ReactorCacheFlusher;

class PostgresCacheFlusherTest extends PostgresTestSupport {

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
