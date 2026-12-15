package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookTable;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;

class PostgresClientLifecycleTest extends PostgresSaveSupport {

    @Test
    void customizersSeePreviousSettingsBeforeReferenceBatchesArePlanned() throws Exception {
        await(observer.query("insert into store(name) values ('one'), ('two'), ('three')").execute());
        await(observer.query("insert into store_book(name, store_id) values ('a',101), ('b',102), ('c',103)").execute());
        var trace = new ArrayList<String>();
        ReactiveCustomizer first = builder -> {
            trace.add("first");
            builder.setDefaultBatchSize(4).setDefaultListBatchSize(3);
        };
        ReactiveCustomizer second = builder -> {
            trace.add("second");
            assertEquals(4, builder.getDefaultBatchSize());
            assertEquals(3, builder.getDefaultListBatchSize());
            builder.setDefaultBatchSize(2);
        };
        var client = clientBuilder(false)
                .addCustomizers(first, null)
                .addCustomizers(List.of(second, first))
                .addInitializers(sql -> trace.add("ready"))
                .build();
        assertEquals(List.of("first", "second", "ready"), trace);
        assertTrue(statements.isEmpty());

        var book = StoreBookTable.$;
        var fetcher = StoreBookFetcher.$.store(StoreFetcher.$.name());
        var rows = await(client.createQuery(book).orderBy(book.id()).select(book.fetch(fetcher)).execute());
        assertEquals(List.of("one", "two", "three"), rows.stream().map(row -> row.store().name()).toList());
        assertEquals(3, statements.size(), statements::toString); // One root query, two reference batches.
    }

    @Test
    void connectionViewsShareTheListenerRegisteredByOneInitializer() throws Exception {
        await(observer.query("insert into store(name) values ('first')").execute());
        var trace = new ArrayList<String>();
        ReactiveInitializer register = sql -> {
            trace.add("initialize");
            sql.getTriggers().addEntityListener(Store.class, event -> trace.add(event.getNewEntity().name()));
        };
        var client = clientBuilder(false).addInitializers(List.of(register))
                .addInitializers(register, null, sql -> trace.add("ready")).build();
        var table = StoreTable.$;
        var tx = await(observer.begin());
        try {
            for (String name : List.of("second", "third")) {
                int count = await(client.withConnection(new VertxReactiveConnection(observer), bound -> {
                    assertSame(client.getTriggers(), bound.getTriggers());
                    return bound.createUpdate(table).set(table.name(), name).where(table.id().eq(101L)).execute();
                }));
                assertEquals(1, count);
            }
        } finally {
            await(tx.rollback());
        }
        assertEquals(List.of("initialize", "ready", "second", "third"), trace);
    }

    @Test
    void callbackFailuresStopConstructionAndRetainTheCause() {
        var failure = new Exception("failed");
        var customizing = clientBuilder(false)
                .addCustomizers(builder -> {
                    throw failure;
                }, builder -> fail("Later customizer ran"))
                .addInitializers(sql -> fail("Unexpected initialization"));
        assertSame(failure, assertThrows(ExecutionException.class, customizing::build).getCause());
        var initializing = clientBuilder(false)
                .addInitializers(sql -> {
                    throw failure;
                }, sql -> fail("Later initializer ran"));
        assertSame(failure, assertThrows(ExecutionException.class, initializing::build).getCause());
        assertTrue(statements.isEmpty());
    }
}
