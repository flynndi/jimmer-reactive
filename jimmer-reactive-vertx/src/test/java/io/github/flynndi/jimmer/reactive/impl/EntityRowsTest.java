package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.Draft;
import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.UnloadedException;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;

class EntityRowsTest {

    private final ReactiveJSqlClientImplementor client = (ReactiveJSqlClientImplementor) ReactiveJSqlClient.newBuilder()
            .setEntityManager(new EntityManager(Book.class)).setConnectionManager(DataSourceFreeQueryTest.NO_CONNECTION)
            .build();

    @Test
    void idOnlyProjectionLeavesNameUnloaded() {
        var book = BookTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, book).select(book.fetch(BookFetcher.$)));
        var result = new ReactiveResultSet(List.of(List.of(1L)::get));
        var value = QueryRows.read(client, plan, result).getFirst();
        assertFalse(value instanceof Draft);
        assertEquals(1L, value.id());
        assertFalse(ImmutableObjects.isLoaded(value, "name"));
        assertThrows(UnloadedException.class, value::name);
    }

    @Test
    void resolvesEveryDraftBeforeReturningTheList() {
        var book = BookTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, book).select(book.fetch(BookFetcher.$.name())));
        var result = new ReactiveResultSet(List.of(List.of(1L, "One")::get, List.of(2L, "Two")::get));
        var values = QueryRows.read(client, plan, result);
        assertEquals(List.of(1L, 2L), values.stream().map(Book::id).toList());
        assertEquals(List.of("One", "Two"), values.stream().map(Book::name).toList());
        for (Book value : values) {
            assertFalse(value instanceof Draft);
            assertTrue(ImmutableObjects.isLoaded(value, "name"));
        }
    }
}
