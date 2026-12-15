package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;
import io.vertx.pgclient.spi.PgDriver;

class BoundClientTest extends PostgresTestSupport {

    @Test
    void callerRetainsTheOnlyConnectionAndControlsRollback() throws Exception {
        var seen = new ArrayList<ReactiveConnection>();
        var client = ReactiveJSqlClient.newBuilder()
                .setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Book.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool, PgDriver.INSTANCE))
                .setExecutor((c, sql, args) -> {
                    seen.add(c);
                    return ReactiveExecutor.DEFAULT.select(c, sql, args);
                }).build();
        var root = assertInstanceOf(ReactiveJSqlClientImplementor.class, client);
        var book = BookTable.$;
        var raw = await(pool.getConnection());
        var existing = new VertxReactiveConnection(raw, PgDriver.INSTANCE);
        try {
            await(raw.query("create temporary table book(id bigint primary key, name text)").execute());
            var tx = await(raw.begin());
            await(raw.query("insert into pg_temp.book values(1, 'Jimmer')").execute());
            var leaked = new AtomicReference<ReactiveConfigurableRootQuery<Long>>();
            var names = await(client.withConnection(existing, bound -> {
                var scoped = assertInstanceOf(ReactiveJSqlClientImplementor.class, bound);
                assertNotSame(root, scoped);
                assertSame(root.getMetadataStrategy(), scoped.getMetadataStrategy());
                assertSame(root.getReader(Book.class), scoped.getReader(Book.class));
                assertNotSame(root.getEntities(), scoped.getEntities());
                var ids = scoped.createQuery(book).select(book.id());
                leaked.set(ids);
                return ids.execute().thenCompose(found -> bound.createQuery(book)
                        .where(book.id().eq(found.getFirst())).select(book.name()).execute());
            }));
            assertEquals(List.of("Jimmer"), names);
            assertEquals(List.of(existing, existing), seen);
            assertInstanceOf(IllegalStateException.class, leaked.get().execute().toCompletableFuture().exceptionNow());
            var empty = leaked.get().limit(0).execute().toCompletableFuture();
            assertInstanceOf(IllegalStateException.class, empty.exceptionNow());
            assertEquals(2, seen.size());
            assertTrue(existing.isTransactionActive());
            assertEquals(1, await(raw.query("select * from pg_temp.book").execute()).size());
            await(tx.rollback());
        } finally {
            await(raw.close());
        }
        assertFalse(await(client.createQuery(book).exists()));
        assertNotSame(existing, seen.getLast());
    }
}
