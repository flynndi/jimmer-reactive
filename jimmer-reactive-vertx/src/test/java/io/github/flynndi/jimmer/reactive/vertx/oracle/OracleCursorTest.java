package io.github.flynndi.jimmer.reactive.vertx.oracle;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.testing.OracleDemand;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.VertxTestSupport;
import io.vertx.oracleclient.OracleBuilder;
import io.vertx.oracleclient.OracleConnectOptions;
import io.vertx.sqlclient.Cursor;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.Tuple;

class OracleCursorTest extends VertxTestSupport {

    @Override
    protected Pool createPool(PoolOptions options) {
        return oraclePool(options, 0);
    }

    private static Pool oraclePool(PoolOptions options, int prefetch) {
        var connect = OracleConnectOptions.fromUri(NativeDatabases.ORACLE)
                .setUser(NativeDatabases.ORACLE_USER).setPassword(NativeDatabases.ORACLE_PASSWORD);
        if (prefetch > 0)
            connect.addProperty("defaultRowPrefetch", Integer.toString(prefetch));
        return OracleBuilder.pool().connectingTo(connect).with(options).build();
    }

    @ParameterizedTest
    @CsvSource({ "true,8,0", "false,8,0", "true,128,0", "false,128,0", "true,8,1024" })
    void cursorReadDoesNotSetJdbcFetchSize(boolean bind, int batch, int prefetch, TestReporter report) throws Exception {
        var observer = await(pool.getConnection());
        try (AutoCloseable release = () -> await(observer.close());
                var probe = new OracleDemand(new VertxReactiveConnection(observer))) {
            var source = oraclePool(new PoolOptions().setMaxSize(1), prefetch);
            try (AutoCloseable stop = () -> await(source.close())) {
                var raw = await(source.getConnection());
                try (AutoCloseable close = () -> await(raw.close())) {
                    var tx = await(raw.begin());
                    try (AutoCloseable rollback = () -> await(tx.rollback())) {
                        int rows = prefetch == 0 ? 10_000 : 512;
                        var statement = await(raw.prepare(probe.sql(bind ? "?" : Integer.toString(rows))));
                        int resumed;
                        try (AutoCloseable finish = () -> await(statement.close())) {
                            var cursor = statement.cursor(bind ? Tuple.of(rows) : Tuple.tuple());
                            resumed = readAndCancel(cursor, probe, batch, prefetch == 0 ? 10 : rows, report);
                            assertTrue(cursor.isClosed());
                        }
                        assertSame(tx, raw.transaction());
                        assertEquals(1, await(raw.query("select 1 from dual").execute()).iterator().next().getInteger(0));
                        assertEquals(resumed, probe.count());
                    }
                }
            }
        }
    }

    private static int readAndCancel(Cursor cursor, OracleDemand probe, int batch, int first, TestReporter report)
            throws Exception {
        try (AutoCloseable cancel = () -> await(cursor.close())) {
            assertEquals(0, probe.count());
            assertEquals(1, await(cursor.read(1)).iterator().next().getInteger(0));
            assertTrue(cursor.hasMore());
            // With defaultRowPrefetch=1024 the server has already evaluated all 512 rows.
            assertEquals(first, probe.count());
            var iterator = await(cursor.read(batch)).iterator();
            for (int i = 2; i <= batch + 1; i++)
                assertEquals(i, iterator.next().getInteger(0));
            assertFalse(iterator.hasNext());
            int resumed = probe.count();
            report.publishEntry("first / resumed", first + " / " + resumed);
            assertTrue(resumed >= first && resumed > batch + 1);
            assertTrue(cursor.hasMore());
            return resumed;
        }
    }

    @Test
    void lobsAreMaterializedBeforeCursorClose() throws Exception {
        String sql = "select rpad(to_clob('x'), 40000, 'x'), to_blob(hextoraw('abcd')) from dual connect by level <= 4";
        Row row = await(pool.withTransaction(raw -> raw.prepare(sql).compose(statement -> {
            var cursor = statement.cursor(Tuple.tuple());
            return cursor.read(1).map(rows -> rows.iterator().next())
                    .eventually(cursor::close).eventually(statement::close);
        })));
        assertEquals("x".repeat(40_000), row.getValue(0));
        assertArrayEquals(new byte[] { (byte) 0xab, (byte) 0xcd }, row.getBuffer(1).getBytes());
    }

    @Test
    void streamCanPauseAndCancelDespiteJdbcPrefetch() throws Exception {
        var raw = await(pool.getConnection());
        try (AutoCloseable close = () -> await(raw.close())) {
            var db = await(raw.begin().map(tx -> new VertxReactiveConnection(raw)));
            try (AutoCloseable rollback = () -> await(raw.transaction().rollback())) {
                var sink = new ManualSubscriber<ReactiveResultSet.Row>();
                var closed = db.stream("select level from dual connect by level <= ?", List.of(10_000), 8, sink);
                try {
                    sink.request(2);
                    assertEquals(2, sink.awaitItems(2, Duration.ofSeconds(10)).size());
                    sink.request(1);
                    var rows = sink.awaitItems(3, Duration.ofSeconds(10));
                    assertEquals(List.of(1, 2, 3), rows.stream().map(row -> ((Number) row.get(0)).intValue()).toList());
                } finally {
                    sink.cancel();
                    await(closed);
                }
                assertEquals(3, sink.itemCount());
                assertEquals(0, sink.terminals());
                assertTrue(db.isTransactionActive());
                assertEquals(1, await(raw.query("select 1 from dual").execute()).iterator().next().getInteger(0));
            }
        }
    }
}
