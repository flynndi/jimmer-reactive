package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.Executor;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DataSourceFreeQueryTest {

    @Test
    void rejectsJdbcBeforeTouchingEvenAnExplicitConnection() {
        var client = (JSqlClientImplementor) QueryClients.newBuilder()
                .setEntityManager(new EntityManager(Book.class)).build();
        var con = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> fail("Unexpected JDBC call " + method));
        var query = client.createQuery(BookTable.$).select(BookTable.$.id());
        assertThrows(UnsupportedOperationException.class, () -> query.execute());
        assertThrows(UnsupportedOperationException.class, () -> query.execute(con));
        assertThrows(UnsupportedOperationException.class, () -> query.stream(con));
        var executor = client.getExecutor();
        var args = new Executor.Args<>(client, con, "select 1", List.of(), null,
                ExecutionPurpose.QUERY, null, null, (stmt, ctx) -> fail("Executed JDBC"));
        assertThrows(UnsupportedOperationException.class, () -> executor.execute(args));
        assertThrows(UnsupportedOperationException.class, () ->
                executor.executeBatch(con, "select 1", null, ExecutionPurpose.QUERY, client));
    }

    @Test
    void preparesBookQueryWithoutJdbcOrDatabind() {
        for (String name : List.of(
                "org.postgresql.util.PGobject",
                "com.fasterxml.jackson.databind.ObjectMapper",
                "tools.jackson.databind.ObjectMapper"
        )) {
            assertThrows(ClassNotFoundException.class, () -> Class.forName(name), name);
        }

        var client = QueryClients.newBuilder()
                .setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Book.class))
                .build();
        var book = BookTable.$;
        var plan = QueryPlan.prepare(client.createQuery(book)
                .where(book.name().eq("Jimmer"))
                .select(book.id()));
        assertEquals("select tb_1_.ID from BOOK tb_1_ where tb_1_.NAME = ?", plan.sql());
        assertEquals(List.of("Jimmer"), plan.variables());
        assertEquals(List.of(plan.sql().length()), plan.variablePositions());

        var codec = client.getJsonCodec();
        var failure = assertThrows(IllegalStateException.class, codec::writer);
        assertTrue(failure.getMessage().contains("Jackson Databind"));
        assertThrows(IllegalStateException.class, () -> codec.readerFor(Book.class));
    }
}
