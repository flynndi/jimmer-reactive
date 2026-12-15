package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;

class PostgresUnionTest extends PostgresTestSupport {

    @Test
    void eachMergeExecutesOnceWithConsecutivePostgresMarkers() throws Exception {
        await(pool.query("create temporary table book(id bigint primary key, name text)").execute());
        await(pool.query("insert into pg_temp.book values (1, 'A'), (2, 'B')").execute());
        var statements = new ArrayList<String>();
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((connection, sql, args) -> {
                    statements.add(sql);
                    assertEquals(List.of(1L, "A"), args);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();
        var book = BookTable.$;
        var left = client.createQuery(book).where(book.id().eq(1L)).select(book.id());
        var right = client.createQuery(book).where(book.name().eq("A")).select(book.id());
        assertEquals(List.of(1L), await(left.union(right).execute()));
        assertEquals(List.of(1L, 1L), await(left.unionAll(right).execute()));
        assertEquals(2, statements.size());
        assertTrue(statements.getFirst().contains(" union "), statements::toString);
        assertTrue(statements.getLast().contains(" union all "), statements::toString);
        for (String sql : statements) {
            assertTrue(sql.contains(".ID = $1"), sql);
            assertTrue(sql.contains(".NAME = $2"), sql);
        }
    }
}
