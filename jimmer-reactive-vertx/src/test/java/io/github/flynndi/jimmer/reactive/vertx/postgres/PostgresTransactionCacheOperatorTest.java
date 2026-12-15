package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator.TABLE_NAME;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.exception.SaveException;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookTable;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;
import io.vertx.core.Future;

class PostgresTransactionCacheOperatorTest extends PostgresSaveSupport {

    @Test
    void deleteRecordsInvalidationOnlyAfterResolvingReferences() throws Exception {
        var operator = new ReactiveTransactionCacheOperator(null, 8, () -> CompletableFuture.completedFuture(null));
        await(pool.withTransaction(c -> Future.fromCompletionStage(operator.initialize(new VertxReactiveConnection(c)))));
        await(observer.query("""
                insert into store(name) values ('referenced'), ('free');
                insert into store_book(name, store_id) values ('book', 101)
                """).execute());
        var client = clientBuilder(true).setTransactionCacheOperator(operator).build();
        var connection = new VertxReactiveConnection(observer);
        var transaction = await(observer.begin());
        try {
            var failed = client.withConnection(connection, sql -> sql.deleteById(Store.class, 101L));
            var error = assertThrows(ExecutionException.class, () -> await(failed));
            assertInstanceOf(SaveException.CannotDissociateTarget.class, error.getCause());
            await(client.withConnection(connection, sql -> sql.createDelete(StoreTable.$)
                    .where(StoreTable.$.id().eq(999L)).execute()));
            assertEquals(0L, pending());
            await(client.withConnection(connection, sql -> sql.deleteById(Store.class, 102L)));
            assertEquals(1L, pending());
        } finally {
            await(transaction.rollback());
        }
        assertEquals(0L, pending());
    }

    @Test
    void allMutationPathsShareTheCallersTransactionAndRetriesRetainTheLog() throws Exception {
        var attempts = new AtomicInteger();
        var operator = new ReactiveTransactionCacheOperator(null, 8, () -> attempts.incrementAndGet() == 1
                ? CompletableFuture.failedFuture(new IllegalStateException("Cache offline"))
                : CompletableFuture.completedFuture(null));
        await(pool.withTransaction(c -> Future.fromCompletionStage(operator.initialize(new VertxReactiveConnection(c)))));
        var client = clientBuilder(false).setTransactionCacheOperator(operator).build();
        var store = StoreTable.$;
        var bookTable = StoreBookTable.$;
        var update = client.createUpdate(store).set(store.name(), "updated");
        assertInstanceOf(IllegalStateException.class,
                assertThrows(ExecutionException.class, () -> await(update.execute())).getCause());
        assertEquals(0L, pending());
        var writer = await(pool.getConnection());
        try {
            var conn = new VertxReactiveConnection(writer);
            var tx = await(writer.begin());
            await(client.withConnection(conn, sql -> sql.save(book("rolled back"), INSERT_ONLY, APPEND)));
            assertEquals(0L, pending());
            await(tx.rollback());
            assertEquals(0L, pending());

            tx = await(writer.begin());
            await(client.withConnection(conn, sql -> sql.save(book("cascade"), INSERT_ONLY, APPEND)));
            var stores = List.of(StoreDraft.$.produce(d -> d.setName("first")), StoreDraft.$.produce(d -> d.setName("second")));
            await(client.withConnection(conn, sql -> sql.saveEntities(stores, INSERT_ONLY, APPEND)));
            await(client.withConnection(conn, sql -> sql.createUpdate(store).set(store.name(), "updated").execute()));
            await(client.withConnection(conn, sql -> sql.createDelete(bookTable).execute()));
            assertEquals(0L, pending());
            await(tx.commit());
        } finally {
            await(writer.close());
        }
        assertEquals(4L, pending());
        assertEquals("Cache offline", assertThrows(ExecutionException.class, () -> await(
                pool.withTransaction(c -> Future.fromCompletionStage(operator.flush(new VertxReactiveConnection(c))))))
                .getCause().getMessage());
        assertEquals(4L, pending());
        assertEquals(4, flush(operator));
        assertEquals(0L, pending());
        assertEquals(2, attempts.get());
    }

    @Test
    void separateDataSourcesUsingTheSameTableDeliverOnlyToTheirOwnSink() throws Exception {
        var delivered = new java.util.ArrayList<String>();
        var catalog = new ReactiveTransactionCacheOperator("catalog", null, 8, () -> {
            delivered.add("catalog");
            return CompletableFuture.completedFuture(null);
        });
        var inventory = new ReactiveTransactionCacheOperator("inventory", null, 8, () -> {
            delivered.add("inventory");
            return CompletableFuture.completedFuture(null);
        });
        await(pool.withTransaction(c -> {
            var conn = new VertxReactiveConnection(c);
            return Future.fromCompletionStage(catalog.initialize(conn)
                    .thenCompose(v -> catalog.recordAll(conn))
                    .thenCompose(v -> inventory.recordAll(conn))
                    .thenCompose(v -> inventory.recordAll(conn)));
        }));
        assertEquals(2, flush(inventory));
        assertEquals(0, flush(inventory));
        assertEquals(1L, pending());
        assertEquals(List.of("inventory"), delivered);
        assertEquals(1, flush(catalog));
        assertEquals(0L, pending());
        assertEquals(List.of("inventory", "catalog"), delivered);
    }

    @Test
    void concurrentStartupUsesTheSameTableForFoldedAndQuotedSchemaNames() throws Exception {
        String schema = await(observer.query("select current_schema()").execute()).iterator().next().getString(0);
        var folded = new ReactiveTransactionCacheOperator(schema.toUpperCase(java.util.Locale.ROOT), 1,
                () -> CompletableFuture.completedFuture(null));
        var quoted = new ReactiveTransactionCacheOperator("\"" + schema + "\"", 1,
                () -> CompletableFuture.completedFuture(null));
        var first = await(observer.begin());
        var connection = new VertxReactiveConnection(observer);
        try {
            await(folded.initialize(connection));
            var secondEntered = new CompletableFuture<Void>();
            var second = pool.withTransaction(c -> {
                var started = quoted.initialize(new VertxReactiveConnection(c));
                secondEntered.complete(null);
                return Future.fromCompletionStage(started);
            });
            await(secondEntered);
            assertFalse(second.isComplete());
            await(folded.recordAll(connection));
            await(first.commit());
            await(second);
        } catch (Throwable failure) {
            if (observer.transaction() != null)
                await(first.rollback());
            throw failure;
        }
        assertEquals(1, flush(quoted));
    }

    @Test
    void separateWorkersSkipLockedRowsAndRolledBackAcknowledgementsCanReplay() throws Exception {
        var calls = new AtomicInteger();
        var firstAck = new CompletableFuture<Void>();
        var entered = new CompletableFuture<Void>();
        var operator = new ReactiveTransactionCacheOperator(null, 1, () -> {
            if (calls.incrementAndGet() == 1) {
                entered.complete(null);
                return firstAck;
            }
            return CompletableFuture.completedFuture(null);
        });
        await(pool.withTransaction(c -> {
            var conn = new VertxReactiveConnection(c);
            return Future.fromCompletionStage(operator.initialize(conn).thenCompose(v -> operator.recordAll(conn))
                    .thenCompose(v -> operator.recordAll(conn)));
        }));
        var firstTx = await(observer.begin());
        var first = operator.flush(new VertxReactiveConnection(observer));
        await(entered);
        try {
            assertEquals(1, flush(operator));
            firstAck.complete(null);
            assertEquals(1, await(first));
        } finally {
            firstAck.complete(null);
            await(firstTx.rollback());
        }
        assertEquals(1L, pending());
        assertEquals(1, flush(operator));
        assertEquals(3, calls.get());
        assertEquals(0L, pending());
    }

    @Test
    void incompleteAcknowledgementRollsBackTheEntireBatchForRetry() throws Exception {
        var operator = new ReactiveTransactionCacheOperator(null, 2, () -> CompletableFuture.completedFuture(null));
        await(pool.withTransaction(c -> {
            var conn = new VertxReactiveConnection(c);
            return Future.fromCompletionStage(operator.initialize(conn).thenCompose(v -> operator.recordAll(conn))
                    .thenCompose(v -> operator.recordAll(conn)));
        }));

        var delivery = pool.withTransaction(c -> {
            // Remove one claimed row in the consumer transaction so the acknowledgement can delete only one of two.
            var missingRow = new ReactiveTransactionCacheOperator(null, 2, () -> c.query(
                    "delete from " + TABLE_NAME + " where id = (select min(id) from " + TABLE_NAME + ")")
                    .execute().<Void> mapEmpty().toCompletionStage());
            return Future.fromCompletionStage(missingRow.flush(new VertxReactiveConnection(c)));
        });
        var error = assertThrows(ExecutionException.class, () -> await(delivery));
        assertInstanceOf(IllegalStateException.class, error.getCause());
        assertEquals(2L, pending());
        assertEquals(2, flush(operator));
        assertEquals(0L, pending());
    }

    private int flush(ReactiveTransactionCacheOperator operator) throws Exception {
        return await(pool.withTransaction(c -> Future.fromCompletionStage(operator.flush(new VertxReactiveConnection(c)))));
    }

    private long pending() throws Exception {
        return await(observer.query("select count(*) from " + TABLE_NAME).execute()).iterator().next().getLong(0);
    }
}
