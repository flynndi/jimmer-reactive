package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookTable;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.SqlConnection;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.fetcher.Issue1434Department;
import org.babyfish.jimmer.sql.model.fetcher.Issue1434DepartmentTable;
import org.babyfish.jimmer.sql.model.fetcher.Issue1434User;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.DepartmentTable;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.model.hr.EmployeeTable;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class PostgresDeleteTest extends PostgresSaveSupport {

    @Test
    void deletesFilteredRowsInTheCallersTransaction() throws Exception {
        await(observer.query("insert into store(name) values ('owner')").execute());
        await(observer.query("insert into store_book(name, store_id) values ('protected', 101), ('one', 101), ('two', 101)").execute());
        var client = clientBuilder(false).addFilters(new Filter<StoreBookProps>() {
            @Override
            public void filter(FilterArgs<StoreBookProps> args) {
                args.where(args.getTable().name().ne("protected"));
            }
        }).build();
        var book = StoreBookTable.$;
        var writer = await(pool.getConnection());
        try {
            var tx = await(writer.begin());
            try {
                var connection = new VertxReactiveConnection(writer);
                int deleted = await(client.withConnection(connection, bound ->
                        bound.createDelete(book).setMode(DeleteMode.PHYSICAL).where(book.id().ge(501L)).execute()));
                int protectedRows = await(client.withConnection(connection, bound ->
                        bound.createDelete(book).where(book.name().eq("protected")).execute()));
                assertEquals(2, deleted);
                assertEquals(0, protectedRows);
                assertEquals(1, countBooks(writer));
                assertEquals(3, countBooks(observer));
            } finally {
                await(tx.rollback());
            }
        } finally {
            await(writer.close());
        }
        assertEquals(3, countBooks(observer));
        var allVisible = client.createDelete(book);
        assertEquals(2, await(allVisible.execute()));
        assertEquals(0, await(allVisible.execute()));
        assertEquals("protected", await(observer.query("select name from store_book").execute()).iterator().next().getString(0));
    }

    @Test
    void reappliesTheCurrentTenantFilterOnEachExecution() throws Exception {
        await(observer.query("insert into store(name) values ('first'), ('second')").execute());
        await(observer.query("""
                insert into store_book(name, store_id) values ('first book', 101), ('second book', 102)
                """).execute());
        var currentStore = new AtomicLong(101);
        var client = clientBuilder(false).addFilters(new Filter<StoreBookProps>() {
            @Override
            public void filter(FilterArgs<StoreBookProps> args) {
                args.where(args.getTable().storeId().eq(currentStore.get()));
            }
        }).build();
        var command = client.createDelete(StoreBookTable.$);
        assertEquals(1, await(command.execute()));
        assertEquals("second book", await(observer.query("select name from store_book").execute()).iterator().next().getString(0));
        currentStore.set(102);
        assertEquals(1, await(command.execute()));
        assertEquals(0, countBooks(observer));
    }

    @Test
    void guardsUnsupportedOperationsBeforeDeletingRows() throws Exception {
        var client = client(false);
        var book = StoreBookTable.$;
        assertFailure(UnsupportedOperationException.class, client.createDelete(StoreTable.$).execute());
        assertFailure(UnsupportedOperationException.class, client.createDelete(book).setMode(DeleteMode.LOGICAL).execute());
        var otherModels = clientBuilder(false, Department.class, Employee.class,
                Issue1434User.class, Issue1434Department.class).build();
        assertFailure(UnsupportedOperationException.class, otherModels.createDelete(DepartmentTable.$).execute());
        assertFailure(UnsupportedOperationException.class, otherModels.createDelete(EmployeeTable.$).setMode(DeleteMode.PHYSICAL).execute());
        assertFailure(UnsupportedOperationException.class, otherModels.createDelete(Issue1434DepartmentTable.$).execute());
        assertFailure(UnsupportedOperationException.class,
                client.createDelete(book).where(book.name().length().plus(book.store().name().length()).gt(2)).execute());
        assertFailure(IllegalStateException.class, client(true).createDelete(book).execute());

        var leaked = await(client.withConnection(new VertxReactiveConnection(observer), bound ->
                CompletableFuture.completedFuture(bound.createDelete(book))));
        assertFailure(IllegalStateException.class, leaked.execute());

        var prepared = client.createDelete(book);
        client.getTriggers().addEntityListener(StoreBook.class, event -> fail("DELETE must first support entity events"));
        assertFailure(UnsupportedOperationException.class, prepared.execute());
    }

    @Test
    void unconditionalDeleteRespectsDatabaseForeignKeys() throws Exception {
        await(observer.query("insert into store(name) values ('owner')").execute());
        await(observer.query("insert into store_book(name, store_id) values ('referenced', 101)").execute());
        await(observer.query("create table bookmark(book_id bigint references store_book)").execute());
        await(observer.query("insert into bookmark values (501)").execute());
        var deleteAll = client(false).createDelete(StoreBookTable.$);
        var error = assertThrows(ExecutionException.class, () -> await(deleteAll.execute()));
        var pg = assertInstanceOf(PgException.class, error.getCause());
        assertEquals("23503", pg.getSqlState(), pg.getMessage());
        assertEquals(1, countBooks(observer));
        await(observer.query("delete from bookmark").execute());
        assertEquals(1, await(deleteAll.execute()));
        assertEquals(0, countBooks(observer));
    }

    private static int countBooks(SqlConnection connection) throws Exception {
        return await(connection.query("select count(*)::integer from store_book").execute()).iterator().next().getInteger(0);
    }

    private static void assertFailure(Class<? extends Throwable> type, CompletionStage<?> stage) {
        assertInstanceOf(type, assertThrows(ExecutionException.class, () -> await(stage)).getCause());
    }
}
