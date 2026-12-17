package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.cache;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.TrackedPgPool;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TestCache;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

@QuarkusTest
@TestProfile(TransactionCacheCancellationTest.SingleConnection.class)
class TransactionCacheCancellationTest extends BookTestSupport {
    public static class SingleConnection implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.<default>.reactive.max-size", "1",
                    "quarkus.jimmer-reactive.<default>.default-schema", "pg_temp",
                    "quarkus.jimmer-reactive.<default>.trigger-type", "transaction-only",
                    "quarkus.jimmer-reactive.<default>.transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.<default>.transaction-cache.flush-interval", "1h");
        }

        @Produces
        @Singleton
        TrackedPgPool trace() {
            return new TrackedPgPool();
        }

        @Produces
        @Singleton
        PausedUpdate pause() {
            return new PausedUpdate();
        }

        @Produces
        ReactiveCacheFactory caches() {
            return new BookCacheFactory(new TestCache());
        }
    }

    static final class PausedUpdate implements ReactiveExecutor {
        final CompletableFuture<Integer> written = new CompletableFuture<>();
        final CompletableFuture<Integer> resume = new CompletableFuture<>();

        @Override
        public CompletionStage<ReactiveResultSet> select(ReactiveConnection connection, String sql, List<Object> args) {
            return DEFAULT.select(connection, sql, args);
        }

        @Override
        public CompletionStage<Integer> update(ReactiveConnection connection, String sql, List<Object> args) {
            return ReactiveExecutor.super.update(connection, sql, args)
                    .thenCompose(count -> written.complete(count) ? resume : CompletableFuture.completedFuture(count));
        }
    }

    @Inject
    Vertx vertx;
    @Inject
    TransactionTestSupport.Boundary boundary;
    @Inject
    MutinyJSqlClient sql;
    @Inject
    PausedUpdate pause;
    @Inject
    TrackedPgPool trace;

    @Test
    void cancelledWriteCannotReplaceItsMarkerOnTheNextTransaction() throws Exception {
        var context = safeContext(vertx);
        var book = TempBookTable.$;
        // Request complete row events so a successful update replaces its marker with precise keys.
        client.getTriggers(true).addEntityListener(TempBook.class, event -> {
        });
        trace.statements.clear();
        int borrows = trace.borrows.get();
        int releases = trace.releases.get();
        var pending = await(onContext(context, () -> Uni.createFrom().item(boundary.run(
                () -> sql.createUpdate(book).set(book.name(), "cancelled").execute()).subscribeAsCompletionStage())));
        try {
            assertEquals(1, await(CompletableFuture.anyOf(pause.written, pending)));
        } finally {
            await(onContext(context, () -> {
                assertTrue(pending.cancel(false));
                return Uni.createFrom().voidItem();
            }));
        }
        // The temporary table is visible only on the original physical connection, once rollback has finished.
        var table = "pg_temp." + ReactiveTransactionCacheOperator.TABLE_NAME;
        assertEquals(0, await(pool.query("select * from " + table).execute().toCompletionStage()).size());
        assertEquals(releases + 1, trace.releases.get());
        int committed = await(onContext(context, () -> boundary.run(() -> sql.findById(TempBook.class, 1L).chain(row -> {
            assertEquals("original", row.name());
            var before = List.copyOf(trace.statements);
            assertTrue(pause.resume.complete(1));
            assertEquals(before, trace.statements);
            return sql.createUpdate(book).set(book.name(), "committed").execute();
        }))));
        assertEquals(1, committed);
        assertEquals(borrows + 2, trace.borrows.get());
        assertEquals(releases + 2, trace.releases.get());
        assertEquals(trace.releases.get(), trace.closeRequests.get());
        // One marker per command. Only the second command inserts keys and deletes its marker.
        assertEquals(List.of("insert", "insert", "insert", "delete"), trace.statements.stream()
                .filter(s -> s.contains(table)).map(s -> s.substring(0, s.indexOf(' '))).toList());
        var logs = await(pool.query("select entity_type, keys_json from " + table).execute().toCompletionStage());
        assertEquals(1, logs.size());
        var row = logs.iterator().next();
        assertEquals(TempBook.class.getName(), row.getString(0));
        assertEquals("[1]", row.getString(1));
    }
}
