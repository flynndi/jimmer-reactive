package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.sqlclient.SqlConnection;

class PostgresConnectionRoutingTest extends PostgresSaveSupport {

    @Test
    void chooseOncePerOperationAndKeepAllDependentQueriesOnThatConnection() throws Exception {
        var primary = await(pool.getConnection());
        try {
            await(primary.query("insert into store(name) values ('primary')").execute());
            // Shadow the same tables only on the replica session, including the fetched association.
            await(observer
                    .query("create temporary table store as select 101::bigint id, 'replica'::text name, null::text website")
                    .execute());
            await(observer
                    .query("create temporary table store_book as select 1::bigint id, 'book'::text name, 101::bigint store_id")
                    .execute());
            var writes = new AtomicInteger();
            var reads = new AtomicInteger();
            var client = clientBuilder(false)
                    .setConnectionManager(counting(primary, writes))
                    .setSlaveConnectionManager(counting(observer, reads))
                    .setDefaultSaveReturningEnabled(false)
                    .build();
            var store = StoreTable.$;
            var names = client.createQuery(store).select(store.name());
            assertEquals("replica", await(names.fetchPage(0, 1)).getRows().getFirst());
            assertEquals(1, reads.get());
            var graph = await(client.findById(StoreFetcher.$.name().books(StoreBookFetcher.$.name()), 101L));
            assertEquals("replica", graph.name());
            assertEquals("book", graph.books().getFirst().name());
            assertEquals(2, reads.get());
            assertEquals(0, writes.get());

            assertEquals("primary", await(client.withConnection(new VertxReactiveConnection(primary),
                    bound -> bound.findById(Store.class, 101L))).name());
            assertEquals(0, writes.get());
            assertEquals("primary", await(names.forUpdate().fetchOne()));
            assertEquals("primary", await(names.forUpdate().fetchPage(0, 1)).getRows().getFirst());
            assertEquals(2, writes.get());

            var change = StoreDraft.$.produce(d -> d.setId(101L).setName("updated"));
            var saved = await(client.saveCommand(change).setMode(SaveMode.UPDATE_ONLY)
                    .execute(StoreFetcher.$.name().website()));
            assertEquals("updated", saved.getModifiedEntity().name());
            assertEquals("omitted", saved.getModifiedEntity().website());
            assertEquals(3, writes.get());
            assertEquals(2, reads.get());

            assertEquals(1L, await(names.forUpdate().fetchUnlimitedCount()));
            assertEquals(4, writes.get());
            var second = client.createQuery(store).select(store.name());
            assertEquals("replica", await(names.union(second).fetchOne()));
            assertEquals(3, reads.get());

            var entities = client.getEntities();
            assertEquals("updated", await(entities.forUpdate().findOneById(Store.class, 101L)).name());
            assertEquals("replica", await(entities.findOneById(Store.class, 101L)).name());
            assertEquals(5, writes.get());
            assertEquals(4, reads.get());
        } finally {
            await(primary.close());
        }
    }

    private static ReactiveConnectionManager counting(SqlConnection connection, AtomicInteger count) {
        return ReactiveConnectionManager.of(() -> {
            count.incrementAndGet();
            return CompletableFuture.completedFuture(new VertxReactiveConnection(connection));
        }, ignored -> CompletableFuture.completedFuture(null));
    }
}
