package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.sqlclient.DatabaseException;

class VertxConnectionManagerTest extends PostgresTestSupport {

    @Test
    void aFailedStatementReturnsTheOnlyConnectionToThePool() throws Exception {
        var manager = VertxReactiveConnection.manager(pool);
        var failed = manager.execute(c -> ReactiveExecutor.DEFAULT.select(c, "select 1 / $1::integer", List.of(0)));
        var error = assertThrows(ExecutionException.class, () -> await(failed));
        assertEquals("22012", assertInstanceOf(DatabaseException.class, error.getCause()).getSqlState());

        var result = await(manager.execute(c -> ReactiveExecutor.DEFAULT.select(c, "select $1::integer", List.of(42))));
        assertEquals(42, result.rows().getFirst().get(0));
        assertEquals(1, await(pool.query("select 1").execute()).iterator().next().getInteger(0));
    }

    @Test
    void anExplicitConnectionBypassesTheBusyPool() throws Exception {
        var manager = VertxReactiveConnection.manager(pool);
        var raw = await(pool.getConnection());
        try {
            var existing = new VertxReactiveConnection(raw);
            var result = await(manager.execute(existing, c -> {
                assertSame(existing, c);
                return c.select("select pg_backend_pid()", List.of());
            }));
            var probe = await(raw.query("select pg_backend_pid()").execute());
            assertEquals(probe.iterator().next().getInteger(0), result.rows().getFirst().get(0));
        } finally {
            await(raw.close());
        }
    }
}
