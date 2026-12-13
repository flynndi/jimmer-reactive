package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.query.MutableQuery;
import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.exception.TooManyResultsException;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.model.*;

class ReactiveQueryTest implements ReactiveConnection {

    private int acquired;
    private final BookTable book = BookTable.$;
    private final ReactiveJSqlClient client = ReactiveJSqlClient.newBuilder()
            .setConnectionManager(ReactiveConnectionManager.of(
                    () -> {
                        acquired++;
                        return completedFuture(this);
                    }, c -> completedFuture(null)))
            .setEntityManager(new EntityManager(Book.class))
            .build();

    private String sql;
    private List<Object> args;
    private List<ReactiveResultSet.Row> rows = List.of();

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        this.sql = sql;
        this.args = args;
        return completedFuture(new ReactiveResultSet(rows));
    }

    @Override
    public boolean isTransactionActive() {
        return false;
    }

    @Test
    void executesTypedQuery() {
        rows = List.of(i -> 7L);
        CompletionStage<List<Long>> result = client.createQuery(book)
                .where(book.name().eq("Jimmer")).select(book.id()).execute();
        assertEquals(List.of(7L), result.toCompletableFuture().resultNow());
        assertEquals("select tb_1_.ID from BOOK tb_1_ where tb_1_.NAME = ?", sql);
        assertEquals(List.of("Jimmer"), args);
    }

    @Test
    void fetchOneChecksCardinalityAndPreservesExplicitLimits() {
        var query = client.createQuery(book).select(book.id());
        assertNull(query.limit(0).fetchOneOrNull().toCompletableFuture().resultNow());
        assertInstanceOf(EmptyResultException.class, query.limit(0).fetchOne().toCompletableFuture().exceptionNow());
        assertEquals(0, acquired);

        assertInstanceOf(EmptyResultException.class, query.fetchOne().toCompletableFuture().exceptionNow());
        assertEquals(List.of(2), args);
        assertNull(query.fetchOneOrNull().toCompletableFuture().resultNow());
        rows = List.of(i -> 7L);
        assertEquals(7L, query.limit(1).fetchOne().toCompletableFuture().resultNow());
        assertEquals(List.of(1), args);
        assertEquals(7L, query.offset(3).fetchOneOrNull().toCompletableFuture().resultNow());
        assertEquals(List.of(2, 3L), args);

        rows = List.of(i -> 7L, i -> 9L);
        assertInstanceOf(TooManyResultsException.class, query.fetchOne().toCompletableFuture().exceptionNow());
        assertInstanceOf(TooManyResultsException.class,
                query.limit(5).fetchOneOrNull().toCompletableFuture().exceptionNow());
        assertEquals(List.of(5), args);
    }

    @Test
    void fetchFirstOnlyLimitsAnUnboundedQuery() {
        var query = client.createQuery(book).orderBy(book.id()).select(book.id());
        assertNull(query.limit(0).fetchFirstOrNull().toCompletableFuture().resultNow());
        assertEquals(0, acquired);
        assertInstanceOf(EmptyResultException.class, query.fetchFirst().toCompletableFuture().exceptionNow());
        assertEquals(List.of(1), args);
        assertNull(query.fetchFirstOrNull().toCompletableFuture().resultNow());

        rows = List.of(i -> 7L, i -> 9L);
        assertEquals(7L, query.limit(5).fetchFirst().toCompletableFuture().resultNow());
        assertEquals(List.of(5), args);
        assertEquals(7L, query.fetchFirstOrNull().toCompletableFuture().resultNow());
        assertEquals(List.of(1), args);
    }

    @Test
    void usesAnExistingMutableQueryHelperAndKeepsTheReactiveSelect() {
        var root = client.createQuery(book);
        applyBookFilter(root);
        var result = root.whereIf(false, () -> fail("Skipped predicate was evaluated"))
                .orderByIf(false, () -> fail("Skipped order was evaluated"))
                .orderByIf(true, () -> List.of(book.id().desc()))
                .select(book.name())
                .execute();
        assertEquals(List.of(), result.toCompletableFuture().resultNow());
        assertTrue(sql.endsWith("where tb_1_.ID > ? order by tb_1_.ID desc"), sql);
        assertEquals(List.of(3L), args);
    }

    private void applyBookFilter(MutableQuery query) {
        query.where(book.id().gt(3L));
    }

    @Test
    void reselectKeepsTheSourceQueryAndRejectsForeignProjections() {
        var source = client.createQuery(book).where(book.id().gt(3L)).select(book.name());
        var count = source.reselect(q -> q.selectCount());
        assertThrows(IllegalArgumentException.class, () -> source.reselect(q -> source));
        assertThrows(IllegalStateException.class, () -> count.reselect(q -> q.select(book.name())));
        assertEquals(0, acquired);
        rows = List.of(i -> 2L);
        assertEquals(2L, count.fetchOne().toCompletableFuture().resultNow());
        assertTrue(sql.contains("count(") && sql.contains("where tb_1_.ID > ?"), sql);
        assertEquals(List.of(3L, 2), args);
        rows = List.of(i -> "Jimmer");
        assertEquals(List.of("Jimmer"), source.execute().toCompletableFuture().resultNow());
        assertTrue(sql.startsWith("select tb_1_.NAME "), sql);
    }

    @Test
    void derivesIndependentPagesAndSkipsZeroLimit() {
        var query = client.createQuery(book).orderBy(book.id().desc()).select(book.name());
        var first = query.limit(3);
        var second = query.limit(5).offset(7);
        assertEquals(List.of(), query.limit(0).offset(7).execute().toCompletableFuture().resultNow());
        assertEquals(0, acquired);

        second.execute().toCompletableFuture().resultNow();
        assertTrue(sql.endsWith("order by tb_1_.ID desc limit ? offset ?"), sql);
        assertEquals(List.of(5, 7L), args);
        first.execute().toCompletableFuture().resultNow();
        assertTrue(sql.endsWith("order by tb_1_.ID desc limit ?"), sql);
        assertEquals(List.of(3), args);
        query.execute().toCompletableFuture().resultNow();
        assertTrue(sql.endsWith("order by tb_1_.ID desc"), sql);
        assertEquals(List.of(), args);
        assertEquals(3, acquired);
    }

    @Test
    void rootExistsExecutesButSubqueryExistsIsAPredicate() {
        var predicate = client.createSubQuery(book).where(book.name().eq("Jimmer")).exists();
        assertEquals(0, acquired);
        CompletionStage<Boolean> empty = client.createQuery(book).where(predicate).exists();
        assertFalse(empty.toCompletableFuture().resultNow());
        assertTrue(sql.startsWith("select 1 from BOOK tb_1_ where exists("), sql);
        assertTrue(sql.endsWith(" limit ?"), sql);
        assertEquals(List.of("Jimmer", 1), args);

        rows = List.of(i -> 1);
        assertTrue(client.createQuery(book).exists().toCompletableFuture().resultNow());
        assertEquals("select 1 from BOOK tb_1_ limit ?", sql);
        assertEquals(List.of(1), args);
    }

    @Test
    void existsKeepsNestedSortingAndDoesNotChangeTheOriginalQuery() {
        var ids = client.createSubQuery(book).orderBy(book.id().desc()).select(book.id()).limit(3);
        var root = client.createQuery(book).where(book.id().in(ids)).orderBy(book.name());
        var selected = root.select(book.id());
        assertFalse(root.exists().toCompletableFuture().resultNow());
        assertTrue(sql.endsWith("order by tb_2_.ID desc limit ?) limit ?"), sql);
        assertEquals(List.of(3, 1), args);
        selected.execute().toCompletableFuture().resultNow();
        assertTrue(sql.endsWith("order by tb_2_.ID desc limit ?) order by tb_1_.NAME asc"), sql);
        assertEquals(List.of(3), args);
    }
}
