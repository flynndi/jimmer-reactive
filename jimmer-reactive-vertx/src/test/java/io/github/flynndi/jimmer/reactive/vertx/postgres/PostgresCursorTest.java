package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.testing.PostgresDemand;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.sqlclient.Cursor;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;

class PostgresCursorTest extends PostgresTestSupport {

    @ParameterizedTest
    @ValueSource(ints = { 10_000, 100_000 })
    void onlyReadsTheRequestedRowsBeforeClosingEarly(int rows) throws Exception {
        withCursor(rows, 3, (cursor, probe) -> {
            assertEquals(List.of(1L, 2L), read(cursor, 2));
            assertTrue(cursor.hasMore());
            probe.assertStable(2);
            assertEquals(List.of(3L), read(cursor, 1));
            assertTrue(cursor.hasMore());
            probe.assertStable(3);
        });
    }

    @Test
    void closingBeforeTheFirstReadDoesNotExecuteTheQuery() throws Exception {
        withCursor(10_000, 0, (cursor, probe) -> assertFalse(cursor.isClosed()));
    }

    @Test
    void lastReadCanReturnFewerRowsThanRequested() throws Exception {
        withCursor(3, 3, (cursor, probe) -> {
            assertEquals(List.of(1L, 2L), read(cursor, 2));
            assertTrue(cursor.hasMore());
            assertEquals(List.of(3L), read(cursor, 2));
            assertFalse(cursor.hasMore());
        });
    }

    private static List<Long> read(Cursor cursor, int count) throws Exception {
        var keys = new ArrayList<Long>();
        await(cursor.read(count)).forEach(row -> keys.add(row.getLong(0)));
        return keys;
    }

    private void withCursor(int rows, int expected, CursorWork work) throws Exception {
        var observers = createPool(new PoolOptions().setMaxSize(1));
        try {
            var observer = await(observers.getConnection());
            try (AutoCloseable release = () -> await(observer.close());
                    var probe = new PostgresDemand(new VertxReactiveConnection(observer))) {
                var connection = await(pool.getConnection());
                try (AutoCloseable close = () -> await(connection.close())) {
                    readInTransaction(connection, probe, rows, work);
                    assertEquals(1, await(connection.query("select 1").execute()).iterator().next().getInteger(0));
                    probe.assertStable(expected);
                }
            }
        } finally {
            await(observers.close());
        }
    }

    private void readInTransaction(SqlConnection connection, PostgresDemand probe, int rows, CursorWork work)
            throws Exception {
        var tx = await(connection.begin());
        try (AutoCloseable rollback = () -> await(tx.rollback())) {
            var statement = await(connection.prepare(probe.sql()));
            try (AutoCloseable finish = () -> await(statement.close())) {
                var cursor = statement.cursor(Tuple.of(rows));
                try (AutoCloseable cancel = () -> await(cursor.close())) {
                    probe.assertStable(0);
                    work.read(cursor, probe);
                }
                assertTrue(cursor.isClosed());
            }
        }
    }

    @FunctionalInterface
    private interface CursorWork {
        void read(Cursor cursor, PostgresDemand probe) throws Exception;
    }
}
