package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.*;
import io.vertx.pgclient.PgException;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class PostgresFilterTest extends PostgresTestSupport {

    @Test
    void appliesOneFilterPerExecutionAndReusesPoolAfterSqlFailure() throws Exception {
        await(pool.query("create temporary table book(id bigint primary key)").execute());
        await(pool.query("insert into pg_temp.book values (1), (2), (3)").execute());
        var sql = new ArrayList<String>();
        var bindings = new ArrayList<List<Object>>();
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Book.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .addFilters(new Filter<BookProps>() {
                    @Override
                    public void filter(FilterArgs<BookProps> args) {
                        args.where(args.getTable().id().gt(1L));
                    }
                })
                .setExecutor((connection, statement, args) -> {
                    sql.add(statement);
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, statement, args);
                }).build();
        var book = BookTable.$;
        var bad = client.createQuery(book).select(book.name());
        var failure = assertThrows(ExecutionException.class, () -> await(bad.execute()));
        assertEquals("42703", assertInstanceOf(PgException.class, failure.getCause()).getSqlState());

        var ids = client.createQuery(book).orderBy(book.id()).select(book.id());
        assertEquals(List.of(2L, 3L), await(ids.execute()));
        assertEquals(List.of(2L, 3L), await(ids.execute()));
        assertEquals(sql.get(1), sql.get(2));
        assertTrue(sql.get(1).contains("where tb_1_.ID > $1"), sql.get(1));
        assertTrue(await(client.createQuery(book).orderBy(book.id().desc()).exists()));
        assertEquals("select 1 from BOOK tb_1_ where tb_1_.ID > $1 limit $2", sql.get(3));
        assertEquals(List.of(List.of(1L), List.of(1L), List.of(1L), List.of(1L, 1)), bindings);
    }
}
