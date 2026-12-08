package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ScalarRowsTest {

    private final JSqlClientImplementor client = (JSqlClientImplementor) QueryClients.newBuilder()
            .setEntityManager(new EntityManager(Book.class)).build();

    @Test
    void resetsTheColumnIndexForEachRow() {
        var book = BookTable.$;
        var plan = QueryPlan.prepare(client.createQuery(book).select(book.id(), book.name()));
        var result = new ReactiveResultSet(List.of(
                List.of(1L, "One")::get, List.of(2L, "Two")::get
        ));
        assertEquals(List.of(new Tuple2<>(1L, "One"), new Tuple2<>(2L, "Two")), QueryRows.read(client, plan, result));
        assertTrue(QueryRows.read(client, plan, new ReactiveResultSet(List.of())).isEmpty());
    }

    @Test
    void preservesScalarNulls() {
        var plan = QueryPlan.prepare(client.createQuery(BookTable.$).select(BookTable.$.id()));
        var result = new ReactiveResultSet(List.of(i -> null, i -> 0L));
        assertEquals(Arrays.asList(null, 0L), QueryRows.read(client, plan, result));
    }
}
