package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.ExecutionException;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.Book;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextPool;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(MultipleDataSourcesTest.Sources.class)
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
        var book = BookTable.$;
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
                                    .chain(() -> sql.findById(Book.class, 1L))
                                    .invoke(saved -> assertEquals("pending", saved.name()))
                                    .chain(() -> Uni.createFrom().failure(rollback));
                        }))));
        assertSame(rollback, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
        assertEquals("original", await(sql.findById(Book.class, 1L).subscribeAsCompletionStage()).name());
        assertEquals("pool", await(sql.findById(Book.class, 2L).subscribeAsCompletionStage()).name());
    }

    @Test
    void aTransactionCannotSwitchDatabasesButTheNextTransactionCan() throws Exception {
        await(inventoryPool.query("create temporary table jimmer_book as select 1::bigint as id, 'inventory'::text as name")
                .execute().toCompletionStage());
        try {
            var book = BookTable.$;
            var context = safeContext(vertx);
            var readFirst = onContext(context, () -> boundary.run(() -> inventory.findById(Book.class, 1L)
                    .invoke(row -> assertEquals("inventory", row.name()))
                    .chain(() -> inventory.createUpdate(book).set(book.name(), "pending")
                            .where(book.id().eq(1L)).execute())
                    .chain(() -> inventory.findById(Book.class, 1L))
                    .invoke(row -> assertEquals("pending", row.name()))
                    .chain(() -> sql.findById(Book.class, 1L))));
            var conflict = assertThrows(ExecutionException.class, () -> await(readFirst)).getCause();
            assertInstanceOf(IllegalStateException.class, conflict);
            assertTrue(conflict.getMessage().contains("inventory"), conflict::getMessage);
            assertEquals("inventory", await(inventory.findById(Book.class, 1L).subscribeAsCompletionStage()).name());

            var switching = onContext(context,
                    () -> boundary
                            .run(() -> sql.createUpdate(book).set(book.name(), "uncommitted").where(book.id().eq(1L)).execute()
                                    .chain(() -> inventory.findById(Book.class, 1L))));
            var cause = assertThrows(ExecutionException.class, () -> await(switching)).getCause();
            assertInstanceOf(IllegalStateException.class, cause);
            assertTrue(cause.getMessage().contains("inventory"), cause::getMessage);
            assertEquals("inventory", await(inventory.findById(Book.class, 1L).subscribeAsCompletionStage()).name());

            var changed = BookDraft.$.produce(b -> b.setId(1L).setName("committed"));
            var saved = await(onContext(context, () -> boundary.run(() -> inventory.saveCommand(changed)
                    .setMode(SaveMode.UPDATE_ONLY).setTransactionRequired(true).execute())));
            assertEquals(1, saved.getAffectedRowCount(Book.class));
            assertEquals("committed", await(inventory.findById(Book.class, 1L).subscribeAsCompletionStage()).name());
            assertEquals("original", await(sql.findById(Book.class, 1L).subscribeAsCompletionStage()).name());
        } finally {
            await(inventoryPool.query("drop table pg_temp.jimmer_book").execute().toCompletionStage());
        }
    }

    private Uni<String> transactionId() {
        var book = BookTable.$;
        return sql.createQuery(book).where(book.id().eq(1L))
                .select(Expression.string().sql("pg_current_xact_id()::text")).fetchOne();
    }

    @Test
    void rejectsAnExistingFrameworkConnectionWhoseDataSourceIsUnknown() throws Exception {
        var foreignPool = new TransactionalContextPool(inventoryPool);
        var work = onContext(safeContext(vertx),
                () -> boundary.run(() -> Uni.createFrom().completionStage(() -> foreignPool.getConnection().toCompletionStage())
                        .chain(conn -> Uni.createFrom().completionStage(() -> conn.close().toCompletionStage()))
                        .chain(() -> sql.findById(Book.class, 1L))));
        var cause = assertThrows(ExecutionException.class, () -> await(work)).getCause();
        assertInstanceOf(IllegalStateException.class, cause);
        assertTrue(cause.getMessage().contains("Cannot verify"), cause::getMessage);
    }
}
