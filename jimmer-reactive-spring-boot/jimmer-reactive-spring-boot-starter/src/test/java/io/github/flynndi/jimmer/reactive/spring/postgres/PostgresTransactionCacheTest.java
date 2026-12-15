package io.github.flynndi.jimmer.reactive.spring.postgres;

import static io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator.TABLE_NAME;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.SysUserProps;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport;
import io.github.flynndi.jimmer.reactive.spring.cache.ReactorCacheFlusher;
import io.github.flynndi.jimmer.reactive.spring.transaction.SpringConnectionManager;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Mono;

class PostgresTransactionCacheTest extends PostgresTestSupport {

    @EnableTransactionManagement
    static class Committed {
        final List<Object> ids = new ArrayList<>();

        @TransactionalEventListener
        void changed(EntityEvent<SysUser> event) {
            ids.add(event.getId());
        }
    }

    private final TestCache cache = new TestCache();

    private AnnotationConfigApplicationContext context(Consumer<AnnotationConfigApplicationContext> setup) {
        return context(factory, setup);
    }

    private AnnotationConfigApplicationContext context(
            ConnectionFactory factory, Consumer<AnnotationConfigApplicationContext> setup) {
        return SpringClientTestSupport.context(factory, ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            ctx.registerBean(R2dbcTransactionManager.class, () -> new R2dbcTransactionManager(factory));
            ctx.registerBean(ReactiveCacheFactory.class, () -> new ReactiveCacheFactory() {
                @Override
                public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                    return cache;
                }
            });
            setup.accept(ctx);
        }, "transaction-cache.enabled", "true", "transaction-cache.batch-size", "1",
                "transaction-cache.flush-interval", "1h");
    }

    @Test
    void flushSeesOnlyCommittedKeysAndAcknowledgesIndependentlyOfTheBusinessTransaction() {
        try (var ctx = context(c -> c.register(Committed.class))) {
            assertSame(ctx.getBean(ReactiveTransactionCacheOperator.class),
                    SpringClientTestSupport.runtime(ctx).getTransactionCacheOperator());
            var sql = ctx.getBean(ReactorJSqlClient.class);
            var flush = ctx.getBean(ReactorCacheFlusher.class).flush();
            var logSize = db.sql("select count(*) from " + TABLE_NAME).mapValue(Long.class).one();
            assertEquals(0L, await(logSize));
            await(db.sql("""
                    insert into sys_user(id, account, email, area, nick_name) values
                        (1, 'first', 'a', 'north', 'a'), (2, 'second', 'b', 'north', 'b')
                    """).then());
            var fields = SysUserFetcher.$.account();
            var first = sql.findOneById(fields, 1L).map(SysUser::account);
            var second = sql.findOneById(fields, 2L).map(SysUser::account);
            assertEquals("first", await(first));
            assertEquals("second", await(second));
            int writes = cache.writes;

            var t = SysUserTable.$;
            var update = sql.createUpdate(t).set(t.account(), "updated").where(t.id().eq(1L)).execute();
            assertEquals(0, await(tx.transactional(update.then(flush))));
            assertTrue(await(db.sql("select data_source = 'default' and property_name is null and reason is null " +
                    "and entity_type = $1 and keys_json::jsonb = '[1]'::jsonb from " + TABLE_NAME)
                    .bind(0, SysUser.class.getName()).mapValue(Boolean.class).one()));
            assertEquals("first", await(first));
            assertEquals(writes, cache.writes);

            // The inner flush must commit the first eviction even if the second update rolls back.
            var rollback = new IllegalStateException("rollback");
            var change = sql.createUpdate(t).set(t.account(), "discarded").where(t.id().eq(2L)).execute();
            assertSame(rollback, assertThrows(IllegalStateException.class, () -> await(tx.transactional(
                    change.then(flush).doOnNext(n -> assertEquals(1, n)).then(Mono.error(rollback))))));
            assertEquals(List.of(1L), ctx.getBean(Committed.class).ids);
            assertEquals(0L, await(logSize));
            assertEquals(0, await(flush));
            assertEquals("second", await(second));
            assertEquals(writes, cache.writes);
            assertEquals("updated", await(first));
            assertEquals(writes + 1, cache.writes);
        }
    }

    @Test
    void cancelledWriteDrainsBeforeReuseAndCannotReplaceItsMarker() {
        try (var trace = new PostgresCacheTrace(factory); var ctx = context(trace.pool, c -> {
        })) {
            var operator = ctx.getBean(ReactiveTransactionCacheOperator.class);
            var transaction = TransactionalOperator.create(ctx.getBean(R2dbcTransactionManager.class));
            var written = new CompletableFuture<Integer>();
            var resume = new CompletableFuture<Integer>();
            var operation = SpringConnectionManager.forFactory(trace.pool).flatMap(manager -> {
                var work = manager.executeCancellable(null, (connection, cancelled) -> operator.recordChanges(connection,
                        cancelled,
                        collect -> connection.update("insert into sys_user(id) values (1)", List.of()).thenCompose(count -> {
                            collect.accept(SysUserProps.ID.unwrap(), 1L);
                            written.complete(count);
                            return resume;
                        })));
                return Mono.fromCompletionStage(work);
            });
            var check = DatabaseClient.create(trace.pool).sql(
                    "select (select count(*) from sys_user) + (select count(*) from " + TABLE_NAME + ")")
                    .mapValue(Long.class).one();
            trace.reset();
            var pending = transaction.transactional(operation).toFuture();
            CompletableFuture<Long> next;
            try {
                assertEquals(1, await(Mono.fromFuture(written)));
                assertTrue(pending.cancel(false));
                // The next transaction must wait for the uncancelled work and rollback on this connection.
                next = transaction.transactional(check).toFuture();
                assertFalse(next.isDone());
                trace.assertRollbacks(0);
                trace.assertReleases(0);
            } finally {
                resume.complete(1);
            }

            assertEquals(0L, await(Mono.fromFuture(next)));
            trace.assertRollbacks(1);
            trace.assertReleases(2);
            var writes = trace.logWrites();
            assertEquals(1, writes.size(), writes::toString);
            assertTrue(writes.getFirst().contains("insert into " + TABLE_NAME + " (data_source)"), writes::toString);
        }
    }

    @Test
    void cancellingAManualFlushKeepsTheCallersTransactionBound() {
        var delivering = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        try (var ctx = context(c -> c.registerBean(ReactiveCacheInvalidator.class, () -> () -> {
            delivering.complete(null);
            return release;
        }))) {
            var sql = ctx.getBean(ReactorJSqlClient.class);
            var flush = ctx.getBean(ReactorCacheFlusher.class).flush();
            await(tx.transactional(sql.save(user(1))));
            var xid = db.sql("select pg_current_xact_id()::text").mapValue(String.class).one();
            try {
                // Cancel only the waiter, while the independent delivery still holds its transaction open.
                var pair = await(
                        tx.transactional(xid.zipWhen(before -> flush.takeUntilOther(Mono.fromFuture(delivering)).then(xid))));
                assertEquals(pair.getT1(), pair.getT2());
            } finally {
                release.complete(null);
            }
        }
    }

    @Test
    void failedDeliveryLeavesFullMarkersForRetryInConfiguredBatches() {
        var attempts = new AtomicInteger();
        var unavailable = new IllegalStateException("sink unavailable");
        try (var ctx = context(c -> c.registerBean(ReactiveCacheInvalidator.class,
                () -> () -> attempts.incrementAndGet() == 1 ? CompletableFuture.failedFuture(unavailable)
                        : CompletableFuture.completedFuture(null)))) {
            var sql = ctx.getBean(ReactorJSqlClient.class);
            var flush = ctx.getBean(ReactorCacheFlusher.class).flush();
            await(tx.transactional(sql.save(user(1)).then(sql.save(user(2)))));
            var markers = db.sql("select count(*) from " + TABLE_NAME + " where entity_type is null " +
                    "and property_name is null and keys_json is null and reason is null").mapValue(Long.class).one();
            assertEquals(2L, await(markers));
            assertSame(unavailable, assertThrows(IllegalStateException.class, () -> await(flush)));
            assertEquals(2L, await(markers));
            assertEquals(1, await(flush));
            assertEquals(1L, await(markers));
            assertEquals(1, await(flush));
            assertEquals(0, await(flush));
            assertEquals(3, attempts.get());
        }
    }
}
