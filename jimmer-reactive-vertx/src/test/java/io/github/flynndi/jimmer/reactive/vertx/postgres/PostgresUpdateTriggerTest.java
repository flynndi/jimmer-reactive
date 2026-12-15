package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookTable;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;
import io.vertx.core.Future;
import io.vertx.sqlclient.SqlConnection;

class PostgresUpdateTriggerTest extends PostgresSaveSupport {

    private final StoreTable store = StoreTable.$;

    @Test
    void locksFilteredRowsAndFiresInIdOrderBeforeCallerCommit() throws Exception {
        await(observer.query("insert into store(name) values ('owner')").execute());
        await(observer.query("""
                insert into store_book(id,name,store_id) overriding system value values
                (2,'two',101),(1,'one',101),(3,'hidden',101),(4,'four',101)
                """).execute());
        var client = clientBuilder(false).addFilters(new Filter<StoreBookProps>() {
            @Override
            public void filter(FilterArgs<StoreBookProps> args) {
                args.where(args.getTable().name().in(List.of("one", "two", "four")));
            }
        }).build();
        var events = new ArrayList<EntityEvent<StoreBook>>();
        client.getTriggers().addEntityListener(StoreBook.class, events::add);
        var book = StoreBookTable.$;
        var writer = await(pool.getConnection());
        try {
            var tx = await(writer.begin());
            int affected = await(client.withConnection(new VertxReactiveConnection(writer),
                    bound -> bound.createUpdate(book).set(book.name(), book.name().upper())
                            .where(book.id().le(3L)).execute()));
            assertEquals(2, affected);
            assertEquals(List.of(1L, 2L), events.stream().map(e -> e.getOldEntity().id()).toList());
            for (var event : events) {
                assertEquals(EntityEvent.Type.UPDATE, event.getType());
                assertEquals(event.getOldEntity().name().toUpperCase(Locale.ROOT), event.getNewEntity().name());
                assertTrue(event.isChanged(StoreBookProps.NAME));
                assertFalse(event.isChanged(StoreBookProps.STORE));
                assertEquals(101, event.getNewEntity().store().id());
            }
            assertEquals(List.of("one", "two", "hidden", "four"), bookNames());
            assertEquals(2, statements.size());
            assertTrue(statements.getFirst().contains("for update"), statements.getFirst());
            await(tx.commit());
        } finally {
            await(writer.close());
        }
        assertEquals(List.of("ONE", "TWO", "hidden", "four"), bookNames());
    }

    @Test
    void ignoresMatchingRowCommittedAfterTheOldSnapshot() throws Exception {
        String insert = "insert into store(name,website) values ('matching','old')";
        await(observer.query(insert).execute());
        var client = clientBuilder(false).setExecutor((connection, sql, args) -> {
            var rows = ReactiveExecutor.DEFAULT.select(connection, sql, args);
            if (sql.contains("for update")) {
                // The writer has locked id 101. Commit id 102 independently before it can issue the UPDATE.
                return rows.thenCompose(locked -> observer.query(insert).execute()
                        .map(locked).toCompletionStage());
            }
            return rows;
        }).build();
        var events = new ArrayList<EntityEvent<Store>>();
        client.getTriggers().addEntityListener(Store.class, events::add);

        int affected = await(pool.withTransaction(raw -> Future.fromCompletionStage(
                client.withConnection(new VertxReactiveConnection(raw),
                        bound -> bound.createUpdate(store).set(store.website(), "new")
                                .where(store.name().eq("matching")).execute()))));
        assertEquals(1, affected);
        assertEquals(List.of(101L), events.stream().map(EntityEvent::getId).toList());
        assertEquals(List.of("new", "old"), await(observer.query("select website from store order by id").execute())
                .stream().map(row -> row.getString(0)).toList());
    }

    @Test
    void requiresTransactionAndSkipsEventsForNoMatchesAndUnchangedRows() throws Exception {
        await(observer.query("insert into store(name,website) values ('first','unchanged')").execute());
        var client = client(false);
        client.getTriggers().addEntityListener(Store.class, event -> fail("Expected no changed rows"));
        var unbound = client.createUpdate(store).set(store.website(), "unchanged").execute();
        assertInstanceOf(IllegalStateException.class,
                assertThrows(ExecutionException.class, () -> await(unbound)).getCause());
        assertTrue(statements.isEmpty());
        int noMatches = await(pool.withTransaction(raw -> Future.fromCompletionStage(update(client, raw, "new", 1))));
        assertEquals(0, noMatches);
        assertEquals(1, statements.size());
        int unchanged = await(pool.withTransaction(raw -> Future.fromCompletionStage(update(client, raw, "unchanged", 101))));
        assertEquals(1, unchanged);
        assertEquals(3, statements.size());
    }

    @Test
    void listenerFailureFinishesThatEventAndPropagatesToCallerRollback() throws Exception {
        await(observer.query("insert into store(name,website) values ('first','old'),('second','old')").execute());
        var client = client(false);
        var calls = new ArrayList<String>();
        var failure = new IllegalArgumentException("rejected by listener");
        client.getTriggers().addEntityListener(Store.class, event -> {
            calls.add("first-" + event.getId());
            throw failure;
        });
        client.getTriggers().addEntityListener(Store.class, event -> calls.add("second-" + event.getId()));
        var transaction = pool.withTransaction(raw -> Future.fromCompletionStage(update(client, raw, "changed", 102)));
        assertSame(failure, assertThrows(ExecutionException.class, () -> await(transaction)).getCause());
        assertEquals(List.of("first-101", "second-101"), calls);
        assertEquals(List.of("old", "old"), await(observer.query("select website from store order by id").execute())
                .stream().map(row -> row.getString(0)).toList());
    }

    private CompletionStage<Integer> update(ReactiveJSqlClient client, SqlConnection writer, String website, long maxId) {
        return client.withConnection(new VertxReactiveConnection(writer),
                bound -> bound.createUpdate(store).set(store.website(), website).where(store.id().le(maxId)).execute());
    }

    private List<String> bookNames() throws Exception {
        return await(observer.query("select name from store_book order by id").execute()).stream()
                .map(row -> row.getString(0)).toList();
    }
}
