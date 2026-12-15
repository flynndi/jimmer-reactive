package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery;
import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;
import io.vertx.pgclient.spi.PgDriver;

class PostgresPageTest extends PostgresTestSupport {

    private record Call(ReactiveConnection connection, String sql, List<Object> args) {
    }

    private final List<Call> calls = new ArrayList<>();
    private ReactiveJSqlClient client;
    private ReactiveConfigurableRootQuery<Long> ids;

    @BeforeEach
    void createBooks() throws Exception {
        await(pool.query(
                "create temporary table book as select i::bigint as id, 'book-' || i as name from generate_series(1, 8) i")
                .execute());
        client = ReactiveJSqlClient.newBuilder()
                .setOffsetOptimizingThreshold(4)
                .setReverseSortOptimizationEnabled(true)
                .setEntityManager(new EntityManager(Book.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool, PgDriver.INSTANCE))
                .setExecutor((connection, sql, args) -> {
                    calls.add(new Call(connection, sql, args));
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();
        var book = BookTable.$;
        ids = client.createQuery(book).orderBy(book.id()).select(book.id());
    }

    @Test
    void countsAndReadsOnOneConnectionAndSkipsOutOfRangeDataQueries() throws Exception {
        var page = await(ids.fetchPage(1, 3));
        assertEquals(List.of(4L, 5L, 6L), page.getRows());
        assertEquals(8, page.getTotalRowCount());
        assertEquals(3, page.getTotalPageCount());
        assertEquals(2, calls.size());
        assertSame(calls.getFirst().connection(), calls.getLast().connection());
        assertTrue(calls.getFirst().sql().contains("count("));
        assertTrue(calls.getLast().sql().endsWith("order by tb_1_.ID asc limit $1 offset $2"));
        assertEquals(List.of(3, 3L), calls.getLast().args());

        calls.clear();
        var afterLast = await(ids.fetchPage(3, 3));
        assertEquals(8, afterLast.getTotalRowCount());
        assertEquals(List.of(), afterLast.getRows());
        assertEquals(1, calls.size());
        assertTrue(calls.getFirst().sql().contains("count("));

        await(pool.query("truncate pg_temp.book").execute());
        calls.clear();
        var empty = await(ids.fetchPage(0, 3));
        assertEquals(List.of(), empty.getRows());
        assertEquals(0, empty.getTotalPageCount());
        assertEquals(1, calls.size());
        assertTrue(calls.getFirst().sql().contains("count("));
    }

    @Test
    void reversesOnlyThePartialTailAndPreservesTheRequestedOrder() throws Exception {
        var page = await(ids.fetchPage(2, 3));
        assertEquals(List.of(7L, 8L), page.getRows());
        assertEquals(8, page.getTotalRowCount());
        assertEquals(2, calls.size());
        assertTrue(calls.getLast().sql().endsWith("order by tb_1_.ID desc limit $1"));
        assertEquals(List.of(2), calls.getLast().args());

        assertEquals(page, await(ids.setReverseSortOptimizationEnabled(false).fetchPage(2, 3)));
        assertTrue(calls.getLast().sql().endsWith("order by tb_1_.ID asc limit $1 offset $2"));
        assertEquals(List.of(3, 6L), calls.getLast().args());
    }

    @Test
    void optimizesDeepEntityPagesAtTheConfiguredThreshold() throws Exception {
        var book = BookTable.$;
        var books = client.createQuery(book).orderBy(book.id()).select(book.fetch(BookFetcher.$.name()));
        assertEquals("book-4", await(books.limit(1, 3).fetchOne()).name());
        assertFalse(calls.getLast().sql().contains("optimize_core_id_"), calls.getLast().sql());
        assertEquals("book-5", await(books.limit(1, 4).fetchOne()).name());
        assertTrue(calls.getLast().sql().contains("optimize_core_id_"), calls.getLast().sql());
    }

    @Test
    void reversesEachSortDirectionAndNullPlacement() throws Exception {
        var book = BookTable.$;
        var group = Expression.numeric().sql(Long.class, "nullif(%e, 0)", book.id().rem(3L));
        var sorted = client.createQuery(book)
                .orderBy(group.asc().nullsLast(), book.id().desc().nullsFirst())
                .select(book.id());

        var tail = await(sorted.setReverseSortOptimizationEnabled(true).fetchPage(2, 3));
        assertEquals(List.of(6L, 3L), tail.getRows());
        assertTrue(calls.getLast().sql().contains("desc nulls first, tb_1_.ID asc nulls last"));
        assertEquals(tail, await(sorted.setReverseSortOptimizationEnabled(false).fetchPage(2, 3)));
    }

    @Test
    void unpagedSizesExecuteTheOriginalQueryOnceAndNegativePageSkipsSql() throws Exception {
        for (int size : new int[] { 0, -1, Integer.MAX_VALUE }) {
            calls.clear();
            var page = await(ids.limit(2, 1).fetchPage(-1, size));
            assertEquals(List.of(2L, 3L), page.getRows());
            assertEquals(2, page.getTotalRowCount());
            assertEquals(1, page.getTotalPageCount());
            assertEquals(1, calls.size());
            assertFalse(calls.getFirst().sql().contains("count("));
        }
        calls.clear();
        var empty = await(ids.fetchPage(-1, 2));
        assertEquals(0, empty.getTotalRowCount());
        assertEquals(List.of(), empty.getRows());
        assertTrue(calls.isEmpty());
    }
}
