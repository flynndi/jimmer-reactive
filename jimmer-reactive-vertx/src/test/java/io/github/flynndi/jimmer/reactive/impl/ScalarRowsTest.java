package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;
import java.util.List;

import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;

class ScalarRowsTest {

    private final ReactiveJSqlClientImplementor client = (ReactiveJSqlClientImplementor) ReactiveJSqlClient.newBuilder()
            .setEntityManager(new EntityManager(Book.class)).setConnectionManager(DataSourceFreeQueryTest.NO_CONNECTION)
            .build();

    @Test
    void resetsTheColumnIndexForEachRow() {
        var book = BookTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, book).select(book.id(), book.name()));
        var result = new ReactiveResultSet(List.of(
                List.of(1L, "One")::get, List.of(2L, "Two")::get));
        assertEquals(List.of(new Tuple2<>(1L, "One"), new Tuple2<>(2L, "Two")), QueryRows.read(client, plan, result));
        assertTrue(QueryRows.read(client, plan, new ReactiveResultSet(List.of())).isEmpty());
    }

    @Test
    void preservesScalarNulls() {
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, BookTable.$).select(BookTable.$.id()));
        var result = new ReactiveResultSet(List.of(i -> null, i -> 0L));
        assertEquals(Arrays.asList(null, 0L), QueryRows.read(client, plan, result));
    }
}
