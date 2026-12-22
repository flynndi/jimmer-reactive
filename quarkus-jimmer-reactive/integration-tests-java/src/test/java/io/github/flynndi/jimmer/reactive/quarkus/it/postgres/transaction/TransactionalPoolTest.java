package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.MultipleDataSourcesProfile;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextPool;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(MultipleDataSourcesProfile.class)
class TransactionalPoolTest extends BookTestSupport {
    @Inject
    Vertx vertx;
    @Inject
    TransactionTestSupport.Boundary boundary;
    @Inject
    MutinyJSqlClient sql;
    @Inject
    @ReactiveDataSource("inventory")
    MutinyJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventoryPool;

    @Test
    void jimmerUsesTheFrameworkTransactionWhileDirectPoolStatementsAutocommit() throws Exception {
        var rollback = new IllegalStateException("rollback the Jimmer mutation");
        var book = TempBookTable.$;
        // Run the bypass before Jimmer borrows the only connection in this pool.
        var wrappedPool = new TransactionalContextPool(pool);
        var failed = onContext(safeContext(vertx),
                () -> boundary.run(() -> Uni.createFrom().completionStage(() -> wrappedPool.preparedQuery(
                        "insert into pg_temp.jimmer_book values (2, 'pool') returning pg_current_xact_id()::text")
                        .execute().toCompletionStage())
                        .chain(rows -> transactionId().chain(first -> {
                            assertNotEquals(rows.iterator().next().getString(0), first);
                            return sql.createUpdate(book).set(book.name(), "pending").where(book.id().eq(1L))
                                    .execute()
                                    .invoke(count -> assertEquals(1, count))
                                    .chain(this::transactionId)
                                    .invoke(second -> assertEquals(first, second))
                                    .chain(() -> sql.findById(TempBook.class, 1L))
                                    .invoke(saved -> assertEquals("pending", saved.name()))
                                    .chain(() -> Uni.createFrom().failure(rollback));
                        }))));
        assertSame(rollback, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
        assertEquals("original", await(sql.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());
        assertEquals("pool", await(sql.findById(TempBook.class, 2L).subscribeAsCompletionStage()).name());
    }

    @Test
    void aTransactionCannotSwitchDatabasesButTheNextTransactionCan() throws Exception {
        await(inventoryPool.query("create temporary table jimmer_book as select 1::bigint as id, 'inventory'::text as name")
                .execute().toCompletionStage());
        try {
            var book = TempBookTable.$;
            var context = safeContext(vertx);
            var readFirst = onContext(context, () -> boundary.run(() -> inventory.findById(TempBook.class, 1L)
                    .invoke(row -> assertEquals("inventory", row.name()))
                    .chain(() -> inventory.createUpdate(book).set(book.name(), "pending")
                            .where(book.id().eq(1L)).execute())
                    .chain(() -> inventory.findById(TempBook.class, 1L))
                    .invoke(row -> assertEquals("pending", row.name()))
                    .chain(() -> sql.findById(TempBook.class, 1L))));
            var conflict = assertThrows(ExecutionException.class, () -> await(readFirst)).getCause();
            assertInstanceOf(IllegalStateException.class, conflict);
            assertTrue(conflict.getMessage().contains("inventory"), conflict::getMessage);
            assertEquals("inventory", await(inventory.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());

            var switching = onContext(context,
                    () -> boundary
                            .run(() -> sql.createUpdate(book).set(book.name(), "uncommitted").where(book.id().eq(1L)).execute()
                                    .chain(() -> inventory.findById(TempBook.class, 1L))));
            var cause = assertThrows(ExecutionException.class, () -> await(switching)).getCause();
            assertInstanceOf(IllegalStateException.class, cause);
            assertTrue(cause.getMessage().contains("inventory"), cause::getMessage);
            assertEquals("inventory", await(inventory.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());

            var changed = TempBookDraft.$.produce(b -> b.setId(1L).setName("committed"));
            var saved = await(onContext(context, () -> boundary.run(() -> inventory.saveCommand(changed)
                    .setMode(SaveMode.UPDATE_ONLY).setTransactionRequired(true).execute())));
            assertEquals(1, saved.getAffectedRowCount(TempBook.class));
            assertEquals("committed", await(inventory.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());
            assertEquals("original", await(sql.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());
        } finally {
            await(inventoryPool.query("drop table pg_temp.jimmer_book").execute().toCompletionStage());
        }
    }

    @Test
    void firstStreamEnlistsAndSubsequentStreamsSeeUncommittedWrites() throws Exception {
        var book = TempBookTable.$;
        var stamp = sql.createQuery(book).select(Expression.string().sql("pg_current_xact_id()::text")).stream();
        var names = sql.createQuery(book).select(book.name()).stream(1);
        var result = onContext(safeContext(vertx), () -> boundary.run(() -> stamp.collect().first()
                .chain(first -> sql.createUpdate(book).set(book.name(), "pending").where(book.id().eq(1L)).execute()
                        .chain(this::transactionId).invoke(next -> assertEquals(first, next)))
                .chain(() -> names.collect().asList())));
        assertEquals(List.of("pending"), await(result));
        assertEquals("pending", await(sql.findOneById(TempBook.class, 1L)).name());
    }

    @Test
    void failedStreamMappingRollsBackTheWrite() throws Exception {
        var book = TempBookTable.$;
        var failure = new IllegalArgumentException("mapping failed");
        var failed = onContext(safeContext(vertx), () -> boundary.run(() -> sql.createUpdate(book)
                .set(book.name(), "pending").where(book.id().eq(1L)).execute()
                .chain(() -> sql.createQuery(book).select(book.name()).stream().map(name -> {
                    assertEquals("pending", name);
                    throw failure;
                }).collect().asList())));
        assertSame(failure, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
        assertEquals("original", await(sql.findOneById(TempBook.class, 1L)).name());
    }

    @Test
    void streamCannotSwitchDataSourcesInAnActiveTransaction() throws Exception {
        var book = TempBookTable.$;
        var foreign = inventory.createQuery(book).select(book.name()).stream();
        var failed = onContext(safeContext(vertx), () -> boundary.run(() -> transactionId()
                .chain(() -> foreign.collect().asList())));
        var error = assertThrows(ExecutionException.class, () -> await(failed)).getCause();
        assertInstanceOf(IllegalStateException.class, error);
        assertTrue(error.getMessage().contains("inventory"), error::getMessage);
    }

    @Test
    void aTransactionalMethodReturningMultiIsRejectedByTheCdiProxy() {
        var book = TempBookTable.$;
        var invoked = new AtomicBoolean();
        var failed = onContext(safeContext(vertx), () -> boundary.directStream(() -> {
            invoked.set(true);
            return sql.createQuery(book).select(book.name()).stream();
        }).collect().asList());
        var error = assertThrows(ExecutionException.class, () -> await(failed)).getCause();
        assertInstanceOf(ClassCastException.class, error);
        assertTrue(error.getMessage().contains(Multi.class.getName()), error::getMessage);
        assertFalse(invoked.get(), "The proxy must return Multi before anyone can subscribe to the deferred Uni");
    }

    @Test
    void returningAColdStreamInsideUniEndsTheTransactionBeforeConsumption() throws Exception {
        var book = TempBookTable.$;
        var owner = safeContext(vertx);
        var rows = await(onContext(owner, () -> boundary.run(() -> sql.createUpdate(book)
                .set(book.name(), "committed").where(book.id().eq(1L)).execute()
                .replaceWith(sql.createQuery(book).select(book.name()).stream()))));
        var late = onContext(owner, () -> rows.collect().asList());
        var error = assertThrows(ExecutionException.class, () -> await(late)).getCause();
        assertInstanceOf(IllegalStateException.class, error);
        assertTrue(error.getMessage().contains("active transaction"), error::getMessage);
        assertEquals("committed", await(sql.findOneById(TempBook.class, 1L)).name());
    }

    private Uni<String> transactionId() {
        var book = TempBookTable.$;
        return sql.createQuery(book).where(book.id().eq(1L))
                .select(Expression.string().sql("pg_current_xact_id()::text")).fetchOne();
    }

    @Test
    void rejectsAnExistingFrameworkConnectionWhoseDataSourceIsUnknown() throws Exception {
        var foreignPool = new TransactionalContextPool(inventoryPool);
        var work = onContext(safeContext(vertx),
                () -> boundary.run(() -> Uni.createFrom().completionStage(() -> foreignPool.getConnection().toCompletionStage())
                        .chain(conn -> Uni.createFrom().completionStage(() -> conn.close().toCompletionStage()))
                        .chain(() -> sql.findById(TempBook.class, 1L))));
        var cause = assertThrows(ExecutionException.class, () -> await(work)).getCause();
        assertInstanceOf(IllegalStateException.class, cause);
        assertTrue(cause.getMessage().contains("Cannot verify"), cause::getMessage);
    }
}
