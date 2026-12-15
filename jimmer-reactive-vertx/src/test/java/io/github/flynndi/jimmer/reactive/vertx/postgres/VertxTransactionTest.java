package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.core.Future;
import io.vertx.core.Vertx;

class VertxTransactionTest extends PostgresTestSupport {

    @Test
    void transactionStateFollowsTheConnectionRatherThanTheWrapper() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var connection = new VertxReactiveConnection(raw);
            assertFalse(connection.isTransactionActive());
            var tx = await(raw.begin());
            assertTrue(connection.isTransactionActive());
            await(tx.rollback());
            assertFalse(connection.isTransactionActive());
        } finally {
            await(raw.close());
        }
    }

    @Test
    void callbackFromAnotherThreadCanOnlySubmitInItsOriginalTransaction() throws Exception {
        var raw = await(pool.getConnection());
        try {
            await(raw.query("create temporary table tx_probe (id int)").execute());
            var adapter = await(raw.begin().map(tx -> {
                assertNotNull(Vertx.currentContext());
                return new VertxReactiveConnection(raw);
            }));
            String insert = "insert into pg_temp.tx_probe values ($1)";
            assertEquals(1, await(adapter.update(insert, List.of(1))));
            var point = await(adapter.createSavepoint());
            assertNotNull(point);
            await(raw.transaction().commit());

            var next = await(raw.begin());
            assertFalse(adapter.isTransactionActive());
            for (var stale : List.of(adapter.update(insert, List.of(2)), adapter.select("select 1", List.of()),
                    adapter.selectBatch(insert + " returning id", List.of(List.of(3))), point.release())) {
                var failure = assertThrows(ExecutionException.class, () -> await(stale));
                assertInstanceOf(IllegalStateException.class, failure.getCause());
            }
            // Even trying the stale savepoint on the driver would abort this transaction.
            var rows = await(raw.query("select id from pg_temp.tx_probe").execute());
            assertEquals(1, rows.size());
            assertEquals(1, rows.iterator().next().getInteger(0));
            await(next.commit());
        } finally {
            await(raw.close());
        }
    }

    @Test
    void theCallerControlsRollbackAndCommit() throws Exception {
        // Qualify every probe so a replacement session cannot touch a permanent table.
        await(pool.query("create temporary table jr_probe (id integer primary key)").execute());
        var manager = VertxReactiveConnection.manager(pool);
        var rollback = new IllegalStateException("rollback requested by caller");

        var failed = pool.withTransaction(raw -> {
            var existing = new VertxReactiveConnection(raw);
            var work = manager.execute(existing, c -> {
                assertSame(existing, c);
                assertTrue(c.isTransactionActive());
                return ReactiveExecutor.DEFAULT.select(c,
                        "insert into pg_temp.jr_probe values ($1) returning id", List.of(7)).thenCompose(inserted -> {
                            assertEquals(7, inserted.rows().getFirst().get(0));
                            return c.select("select id from pg_temp.jr_probe", List.of());
                        });
            });
            return Future.fromCompletionStage(work).map(rows -> {
                assertEquals(7, rows.rows().getFirst().get(0));
                assertTrue(existing.isTransactionActive());
                throw rollback;
            });
        });

        var error = assertThrows(ExecutionException.class, () -> await(failed));
        assertSame(rollback, error.getCause());
        var outside = await(manager.execute(c -> {
            assertFalse(c.isTransactionActive());
            return c.select("select id from pg_temp.jr_probe", List.of());
        }));
        assertTrue(outside.rows().isEmpty());

        await(pool.withTransaction(raw -> Future.fromCompletionStage(
                manager.execute(new VertxReactiveConnection(raw),
                        c -> c.select("insert into pg_temp.jr_probe values ($1) returning id", List.of(8))))));
        var committed = await(pool.query("select id from pg_temp.jr_probe").execute());
        assertEquals(8, committed.iterator().next().getInteger(0));
    }
}
