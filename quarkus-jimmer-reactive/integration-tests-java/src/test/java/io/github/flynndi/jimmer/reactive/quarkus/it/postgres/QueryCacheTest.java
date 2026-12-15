package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.ExecutionException;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.Book;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.it.FilterFolderFetcher;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(QueryCacheProfile.class)
class QueryCacheTest extends BookTestSupport {
    @Inject
    QueryCacheProfile.State state;
    @Inject
    Vertx vertx;
    @Inject
    Boundary boundary;
    @Inject
    MutinyJSqlClient mutiny;
    @Inject
    ReactiveCacheFlusher flusher;
    @Inject
    @ReactiveDataSource("inventory")
    Pool stock;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    MutinyJSqlClient inventoryMutiny;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveCacheFlusher inventoryFlusher;

    @Test
    void cachesAndTransactionLogsUseTheQuarkusDataSourceNames() {
        assertEquals(DataSourceUtil.DEFAULT_DATASOURCE_NAME, client.getCaches().getDataSource());
        assertEquals(DataSourceUtil.DEFAULT_DATASOURCE_NAME, flusher.operator().getDataSource());
        assertEquals("inventory", inventory.getCaches().getDataSource());
        assertEquals("inventory", inventoryFlusher.operator().getDataSource());
    }

    @Test
    void namedFactoryOverridesDefaultAndCallbacksAreCombined() throws Exception {
        assertEquals(1, state.defaultFactories);
        assertEquals(1, state.inventoryFactories);
        fetchWithFieldFilter(client, pool);
        assertEquals(1, state.globalAbandoned);
        assertEquals(0, state.inventoryAbandoned);
        fetchWithFieldFilter(inventory, stock);
        assertEquals(2, state.globalAbandoned);
        assertEquals(1, state.inventoryAbandoned);
    }

    private static void fetchWithFieldFilter(ReactiveJSqlClient sql, Pool pool) throws Exception {
        await(pool.query("""
                create temporary table jr_filter_folder(id bigint primary key, name text, parent_id bigint);
                insert into pg_temp.jr_filter_folder values (1, 'root', null), (2, 'child', 1)
                """).execute().toCompletionStage());
        try {
            var fields = FilterFolderFetcher.$.children(FilterFolderFetcher.$.name(),
                    cfg -> cfg.filter(args -> args.orderBy(args.getTable().id().desc())));
            assertEquals("child", await(sql.findById(fields, 1L)).children().getFirst().name());
        } finally {
            await(pool.query("drop table pg_temp.jr_filter_folder").execute().toCompletionStage());
        }
    }

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() throws Exception {
        var context = safeContext(vertx);
        var book = BookDraft.$.produce(d -> d.setId(2L).setName("new"));
        var insert = mutiny.saveCommand(book).setMode(SaveMode.INSERT_ONLY).execute();
        var rollback = new IllegalStateException("roll back book");
        var failed = onContext(context, () -> boundary.run(() -> insert.invoke(row -> {
            throw rollback;
        })));
        assertSame(rollback, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
        var rows = pool.query("select id from pg_temp.jimmer_book where id = 2");
        assertEquals(0, await(rows.execute().toCompletionStage()).size());
        assertPending(pool, flusher, 0);
        await(onContext(context, () -> boundary.run(() -> insert)));
        assertEquals(1, await(rows.execute().toCompletionStage()).size());
        // Both pools see the same physical log. The named consumer cannot take the default row.
        assertPending(stock, flusher, 1);
        assertEquals(0, await(inventoryFlusher.flush().subscribeAsCompletionStage()));
        assertFlushedOnce(pool, flusher, state.books);
    }

    @Test
    void evenTheFirstTransactionalReadBypassesTheCacheAndRollbackDoesNotPublish() throws Exception {
        assertEquals("original", await(client.findById(Book.class, 1L)).name());
        var reads = state.books.reads;
        var writes = state.books.writes;
        assertTrue(reads > 0 && writes > 0);
        var rollback = new IllegalStateException("rollback");
        var book = BookTable.$;
        var result = onContext(safeContext(vertx), () -> boundary.run(() -> mutiny.findById(Book.class, 1L)
                .invoke(row -> assertEquals("original", row.name()))
                .chain(row -> mutiny.createUpdate(book).set(book.name(), "uncommitted").execute())
                .chain(count -> mutiny.findById(Book.class, 1L))
                .invoke(row -> {
                    assertEquals("uncommitted", row.name());
                    throw rollback;
                })));
        assertSame(rollback, assertThrows(ExecutionException.class, () -> await(result)).getCause());
        assertEquals(reads, state.books.reads);
        assertEquals(writes, state.books.writes);
        assertEquals(0, await(flusher.flush().subscribeAsCompletionStage()));
        assertEquals("original", await(client.findById(Book.class, 1L)).name());
        assertEquals(writes, state.books.writes);
    }

    @Test
    void committedKeysAreRetriedAndOnlyTheWritingSourceIsEvicted() throws Exception {
        await(stock.query("create temporary table jimmer_book as select 1::bigint id, 'stock'::text name")
                .execute().toCompletionStage());
        try {
            assertEquals("original", await(client.findById(Book.class, 1L)).name());
            assertEquals("stock", await(inventory.findById(Book.class, 1L)).name());
            var book = BookTable.$;
            assertEquals(1, await(onContext(safeContext(vertx),
                    () -> boundary.run(() -> inventoryMutiny.createUpdate(book).set(book.name(), "changed").execute()))));
            assertPending(pool, inventoryFlusher, 1);
            assertEquals(0, await(flusher.flush().subscribeAsCompletionStage()));
            state.books.failNextEviction = true;
            assertThrows(ExecutionException.class, () -> await(inventoryFlusher.flush().subscribeAsCompletionStage()));
            assertEquals("stock", await(inventory.findById(Book.class, 1L)).name());
            assertEquals(0, state.inventoryEvictions);

            assertTrue(await(inventoryFlusher.flush().subscribeAsCompletionStage()) > 0);
            assertEquals(1, state.inventoryEvictions);
            assertEquals(0, await(inventoryFlusher.flush().subscribeAsCompletionStage()));
            var writes = state.books.writes;
            assertEquals("original", await(client.findById(Book.class, 1L)).name());
            assertEquals(writes, state.books.writes);
            assertEquals("changed", await(inventory.findById(Book.class, 1L)).name());
            assertEquals(writes + 1, state.books.writes);
        } finally {
            await(stock.query("drop table if exists pg_temp.jimmer_book").execute().toCompletionStage());
        }
    }
}
