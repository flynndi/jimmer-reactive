package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletionStage;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

class QueryExecutionTest implements ReactiveConnection {

    private int acquired;
    private int released;
    private final RuntimeException failure = new IllegalArgumentException("row mapping");

    @Test
    void shortCircuitsEmptyQueriesAndReleasesOnMappingFailure() {
        var client = (JSqlClientImplementor) QueryClients.newBuilder()
                .setEntityManager(new EntityManager(Book.class)).build();
        var manager = ReactiveConnectionManager.of(
                () -> { acquired++; return completedFuture(this); },
                c -> { released++; return completedFuture(null); }
        );
        var execution = new QueryExecution(client, manager, ReactiveExecutor.DEFAULT, null);
        var book = BookTable.$;
        var query = client.createQuery(book).where(book.name().eq("a?")).select(book.id());
        assertEquals(List.of(), execution.execute(query.limit(0)).toCompletableFuture().resultNow());
        assertEquals(0, acquired);
        var result = execution.execute(query).toCompletableFuture();
        assertSame(failure, result.exceptionNow());
        assertEquals(1, acquired);
        assertEquals(1, released);
    }

    @Override
    public String renderSql(String sql, List<Integer> positions, int count) {
        assertEquals(1, count);
        assertEquals(List.of(sql.length()), positions);
        return sql.substring(0, sql.length() - 1) + "$1";
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        assertTrue(sql.endsWith("NAME = $1"));
        assertEquals(List.of("a?"), args);
        return completedFuture(new ReactiveResultSet(List.of(index -> { throw failure; })));
    }

    @Override public boolean isTransactionActive() { return false; }
}
