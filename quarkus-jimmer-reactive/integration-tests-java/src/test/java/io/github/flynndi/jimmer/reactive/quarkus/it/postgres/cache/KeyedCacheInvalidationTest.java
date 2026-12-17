package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.cache;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import jakarta.inject.Inject;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.test.junit.QuarkusTest;
import io.vertx.sqlclient.Pool;

@QuarkusTest
class KeyedCacheInvalidationTest {

    @Inject
    Pool pool;

    @Test
    void mergesTypedOwnerIdsByEntityPropertyAndReason() throws Exception {
        record Eviction(ImmutableType type, ImmutableProp prop, Set<?> keys, String reason) {
        }
        var events = new ArrayList<Eviction>();
        var clears = new java.util.concurrent.atomic.AtomicInteger();
        var sink = new ReactiveCacheInvalidator() {
            public CompletionStage<Void> invalidateAll() {
                clears.incrementAndGet();
                return CompletableFuture.completedFuture(null);
            }

            public CompletionStage<Void> invalidateKeys(ImmutableType type, ImmutableProp prop, Set<?> keys, String reason) {
                events.add(new Eviction(type, prop, keys, reason));
                return CompletableFuture.completedFuture(null);
            }
        };
        var operator = new ReactiveTransactionCacheOperator("pg_temp", 32, sink);
        var type = ImmutableType.get(TempBook.class);
        var name = type.getProp("name");
        // A session-local table keeps this test isolated even when the datasource is shared.
        var raw = await(pool.getConnection().toCompletionStage());
        try {
            var conn = new VertxReactiveConnection(raw);
            var tx = await(raw.begin().toCompletionStage());
            await(operator.initialize(conn));
            await(operator.deleteAll(conn, type, List.of(1L, 2L), null));
            await(operator.deleteAll(conn, type, List.of(2L, 3L), null));
            await(operator.deleteAll(conn, name, List.of(2L), "edit"));
            await(tx.commit().toCompletionStage());
            tx = await(raw.begin().toCompletionStage());
            assertEquals(3, await(operator.flush(conn)));
            await(tx.commit().toCompletionStage());
            assertEquals(List.of(new Eviction(type, null, Set.of(1L, 2L, 3L), null),
                    new Eviction(type, name, Set.of(2L), "edit")), events);
            assertEquals(0, clears.get());

            tx = await(raw.begin().toCompletionStage());
            await(operator.deleteAll(conn, name, List.of(7L), "move"));
            await(operator.recordAll(conn));
            await(tx.commit().toCompletionStage());
            tx = await(raw.begin().toCompletionStage());
            assertEquals(2, await(operator.flush(conn)));
            await(tx.commit().toCompletionStage());
            assertEquals(1, clears.get());
            assertEquals(2, events.size());
        } finally {
            await(raw.close().toCompletionStage());
        }
    }
}
