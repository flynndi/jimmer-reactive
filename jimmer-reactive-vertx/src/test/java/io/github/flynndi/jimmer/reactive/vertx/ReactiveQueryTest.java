package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.model.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletionStage;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

class ReactiveQueryTest implements ReactiveConnection {

    private int acquired;
    private final BookTable book = BookTable.$;
    private final ReactiveJSqlClient client = ReactiveJSqlClient.newBuilder()
            .setConnectionManager(ReactiveConnectionManager.of(
                    () -> { acquired++; return completedFuture(this); }, c -> completedFuture(null)))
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

    @Override public boolean isTransactionActive() { return false; }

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
