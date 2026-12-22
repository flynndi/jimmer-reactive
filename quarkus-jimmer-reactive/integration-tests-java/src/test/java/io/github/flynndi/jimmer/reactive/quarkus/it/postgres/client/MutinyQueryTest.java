package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.client;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.exception.TooManyResultsException;
import org.babyfish.jimmer.sql.runtime.TupleMapper;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactivePageSource;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Future;

@QuarkusTest
class MutinyQueryTest extends BookTestSupport {

    @Inject
    MutinyJSqlClient sql;
    private final TempBookTable book = TempBookTable.$;

    @Test
    void projectsTuplesAndMappedRowsFromGeneratedTables() throws Exception {
        var root = sql.createQuery(book);
        Uni<Tuple2<Long, String>> tuple = root.select(book.id(), book.name()).fetchOne();
        assertEquals(new Tuple2<>(1L, "original"), await(tuple));

        record Summary(long id, String title) {
        }
        var mapper = new TupleMapper<Summary>() {
            @Override
            public List<Selection<?>> getSelections() {
                return List.of(book.id(), book.name());
            }

            @Override
            public Summary createTuple(Object[] row) {
                return new Summary((Long) row[0], (String) row[1]);
            }
        };
        assertEquals(new Summary(1L, "original"), await(root.select(mapper).fetchOne()));
    }

    @Test
    void streamsConfiguredAndMergedQueriesOnTheBoundTransaction() throws Exception {
        var result = pool.withTransaction(raw -> Future.fromCompletionStage(
                sql.withConnection(new VertxReactiveConnection(raw), bound -> {
                    var names = bound.createQuery(book).where(book.id().eq(1L)).select(book.name());
                    var other = bound.createQuery(book).select(book.name());
                    return names.stream().collect().asList().chain(first -> {
                        assertEquals(List.of("original"), first);
                        return names.unionAll(other).stream(1).collect().asList();
                    });
                }).subscribeAsCompletionStage()));
        assertEquals(List.of("original", "original"), await(result.toCompletionStage()));
    }

    @Test
    void preservesCardinalityAcrossSetOperationsAndEmptyResults() throws Exception {
        var names = sql.createQuery(book).select(book.name());
        var duplicate = sql.createQuery(book).select(book.name());
        assertEquals("original", await(names.union(duplicate).fetchOne()));
        var all = names.unionAll(duplicate);
        assertEquals(List.of("original", "original"), await(all.execute()));
        assertEquals("original", await(all.fetchFirst()));
        var tooMany = assertThrows(ExecutionException.class, () -> await(all.fetchOneOrNull()));
        assertInstanceOf(TooManyResultsException.class, tooMany.getCause());

        var missing = sql.createSubQuery(book).where(book.id().eq(99L)).exists();
        var root = sql.createQuery(book).where(missing);
        assertFalse(await(root.exists()));
        var empty = root.select(book.name());
        assertNull(await(empty.fetchFirstOrNull()));
        assertNull(await(empty.fetchOneOrNull()));
        var noRows = assertThrows(ExecutionException.class, () -> await(empty.fetchOne()));
        assertInstanceOf(EmptyResultException.class, noRows.getCause());
    }

    @Test
    void customPagesSlicesAndReselectionShareTheSamePredicate() throws Exception {
        await(pool.query("insert into pg_temp.jimmer_book values (2, 'second'), (3, 'excluded')")
                .execute().toCompletionStage());
        var names = sql.createQuery(book).where(book.id().le(2L)).orderBy(book.id()).select(book.name());
        assertEquals(List.of(1L, 2L), await(names.reselect(s -> s.select(book.id())).execute()));
        assertEquals(3L, await(sql.createQuery(book).selectCount().fetchOne()));
        assertEquals(2L, await(names.limit(1).fetchUnlimitedCount()));

        record BookPage(List<String> names, long count, ReactivePageSource source) {
        }
        assertEquals(new BookPage(List.of("second"), 2L, new ReactivePageSource(1, 1)),
                await(names.fetchPage(1, 1, BookPage::new)));
        var slice = await(names.fetchSlice(1, 0));
        assertEquals(List.of("original"), slice.getRows());
        assertTrue(slice.isHead());
        assertFalse(slice.isTail());
    }

    @Test
    void locksTheRowInTheSuppliedPostgresTransaction() throws Exception {
        var raw = await(pool.getConnection().toCompletionStage());
        try {
            var tx = await(raw.begin().toCompletionStage());
            try {
                var locked = sql.withConnection(new VertxReactiveConnection(raw),
                        bound -> bound.createQuery(book).where(book.id().eq(1L)).select(book.name())
                                .forUpdate(LockMode.UPDATE, LockWait.NO_WAIT).fetchOne());
                assertEquals("original", await(locked));
                // FOR UPDATE records the locking transaction ID in the tuple's xmax.
                var rows = await(raw.query("""
                        select xmax::text = pg_current_xact_id()::text from pg_temp.jimmer_book where id = 1
                        """).execute().toCompletionStage());
                assertTrue(rows.iterator().next().getBoolean(0));
            } finally {
                await(tx.rollback().toCompletionStage());
            }
        } finally {
            await(raw.close().toCompletionStage());
        }
    }
}
