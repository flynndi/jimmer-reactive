package io.github.flynndi.jimmer.reactive.quarkus.it.support;

import static io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator.TABLE_NAME;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.transaction.Transactional;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntryTable;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

public class TransactionTestSupport {
    public static Context safeContext(Vertx vertx) {
        var context = VertxContext.getOrCreateDuplicatedContext(vertx);
        VertxContextSafetyToggle.setContextSafe(context, true);
        return context;
    }

    public static <T> CompletionStage<T> onContext(Context context, Supplier<Uni<T>> work) {
        var result = new CompletableFuture<T>();
        context.runOnContext(ignored -> Uni.createFrom().deferred(work::get).subscribe()
                .with(result::complete, result::completeExceptionally));
        return result;
    }

    public static Uni<String> assertStoredCode(MutinyJSqlClient client, long id, String expected) {
        var table = AuditedEntryTable.$;
        return client.createQuery(table).where(table.id().eq(id)).select(table.code()).fetchOne()
                .invoke(code -> assertEquals(expected, code));
    }

    public static void assertPending(Pool pool, ReactiveCacheFlusher flusher, int expected) throws Exception {
        var sql = "select count(*) from " + TABLE_NAME + " where data_source = ?";
        var result = await(VertxReactiveConnection.manager(pool).execute(db -> db.select(
                db.renderSql(sql, List.of(sql.length()), 1), List.of(flusher.operator().getDataSource()))));
        assertEquals(expected, ((Number) result.rows().getFirst().get(0)).intValue());
    }

    public static void assertFlushedOnce(Pool pool, ReactiveCacheFlusher flusher, MutinyJSqlClient client) throws Exception {
        assertFlushedOnce(pool, flusher,
                assertInstanceOf(TestCache.class, client.getCaches().getObjectCache(AuditedEntry.class)));
    }

    public static void assertFlushedOnce(Pool pool, ReactiveCacheFlusher flusher, TestCache cache) throws Exception {
        assertPending(pool, flusher, 1);
        int before = cache.clears;
        assertEquals(1, await(flusher.flush().subscribeAsCompletionStage()));
        assertEquals(before + 1, cache.clears);
        assertPending(pool, flusher, 0);
        assertEquals(0, await(flusher.flush().subscribeAsCompletionStage()));
        assertEquals(before + 1, cache.clears);
    }

    @ApplicationScoped
    public static class Boundary {
        @Transactional
        public <T> Multi<T> directStream(Supplier<Multi<T>> work) {
            return work.get();
        }

        @Transactional
        public <T> Uni<T> run(Supplier<Uni<T>> work) {
            return work.get();
        }
    }
}
