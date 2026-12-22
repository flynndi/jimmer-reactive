package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.PostgresDemand;
import io.github.flynndi.jimmer.reactive.testing.PostgresStreamTests;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.core.Future;
import io.vertx.sqlclient.Cursor;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;

class PostgresCursorTest extends PostgresTestSupport {

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 128, 129, 256, 100_000 })
    void streamsOrderedQueriesThroughOnePoolSlot(int rows, TestReporter report) throws Exception {
        var transactions = new ReactiveConnectionManager() {
            @Override
            public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
                return pool.<R> withTransaction(c -> Future.fromCompletionStage(work.apply(new VertxReactiveConnection(c))))
                        .toCompletionStage();
            }
        };
        var observers = createPool(new PoolOptions().setMaxSize(1));
        try (AutoCloseable close = () -> await(observers.close())) {
            var observer = await(observers.getConnection());
            try (AutoCloseable release = () -> await(observer.close())) {
                var backend = pool.query("select pg_backend_pid()");
                var pid = await(backend.execute()).iterator().next().getInteger(0);
                PostgresStreamTests.verify(rows, new VertxReactiveConnection(observer), transactions,
                        new VertxPostgresDialect(), ReactiveExecutor.DEFAULT, report);
                assertEquals(pid, await(backend.execute()).iterator().next().getInteger(0));
            }
        }
    }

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

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void runsLookupsOnTheSameTransactionWithoutDrainingThePortal(boolean bind) throws Exception {
        withProbe(3, (raw, probe) -> {
            var db = await(raw.begin().map(tx -> new VertxReactiveConnection(raw)));
            try (AutoCloseable rollback = () -> await(raw.transaction().rollback())) {
                // Only this session can see the temporary table and its uncommitted rows.
                await(db.update("create temporary table jr_lookup(id bigint primary key) on commit drop", List.of()));
                await(db.update("insert into jr_lookup values (1), (2), (3)", List.of()));
                var sql = bind ? probe.sql() : probe.sql(10_000);
                var sink = new ManualSubscriber<ReactiveResultSet.Row>();
                var closed = ReactiveExecutor.DEFAULT.stream(db, sql, bind ? List.of(10_000) : List.of(), 8, sink);
                try {
                    int offset = 0;
                    for (int count : List.of(2, 1)) {
                        sink.request(count);
                        int total = offset + count;
                        var ids = sink.awaitItems(total, Duration.ofSeconds(10)).subList(offset, total)
                                .stream().map(row -> row.get(0)).toList();
                        assertEquals(LongStream.rangeClosed(offset + 1, total).boxed().toList(), ids);
                        probe.assertStable(total);
                        var lookup = "select id from jr_lookup where id between $1 and $2 order by id";
                        var keys = List.of(ids.getFirst(), ids.getLast());
                        var results = await(ReactiveExecutor.DEFAULT.select(db, lookup, keys));
                        assertEquals(ids, results.rows().stream().map(row -> row.get(0)).toList());
                        assertEquals(1, openPortals(raw, sql));
                        probe.assertStable(total);
                        offset = total;
                    }
                } finally {
                    sink.cancel();
                    await(closed);
                }
                assertEquals(0, sink.terminals());
                assertEquals(3, sink.itemCount());
                assertEquals(0, openPortals(raw, sql));
                assertTrue(db.isTransactionActive());
                assertEquals(3L, await(db.select("select count(*) from jr_lookup", List.of())).rows().getFirst().get(0));
            }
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

    @ParameterizedTest
    @ValueSource(ints = { 10_000, 100_000 })
    void streamingStopsAtEachRequestAndReleasesThePortalOnCancel(int rows) throws Exception {
        assertStream(rows, List.of(2, 1), 2, 1);
    }

    @Test
    void largeRequestIsSplitIntoBoundedReads() throws Exception {
        assertStream(10_000, List.of(8, 8, 1), 17);
    }

    @Test
    void unlimitedDemandStillReadsBoundedBatchesUntilTheShortLastBatch() throws Exception {
        assertStream(11, List.of(8, 8), Long.MAX_VALUE);
    }

    @Test
    void exactBatchWaitsForMoreDemandBeforeCheckingForEof() throws Exception {
        assertStream(8, List.of(8, 1), 8, 1);
    }

    private void assertStream(int rows, List<Integer> expectedReads, long... requests) throws Exception {
        long total = Arrays.stream(requests).sum();
        withProbe((int) Math.min(rows, total), (raw, probe) -> {
            var reads = new ArrayList<Integer>();
            var db = await(raw.begin().map(tx -> new VertxReactiveConnection(trace(SqlConnection.class, raw, reads))));
            try (AutoCloseable rollback = () -> await(raw.transaction().rollback())) {
                var subscriber = new ManualSubscriber<ReactiveResultSet.Row>();
                var work = ReactiveExecutor.DEFAULT.stream(db, probe.sql(), List.of(rows), 8, subscriber);
                try {
                    probe.assertStable(0);
                    long requested = 0;
                    for (long count : requests) {
                        subscriber.request(count);
                        requested += count;
                        int n = (int) Math.min(rows, requested);
                        var items = subscriber.awaitItems(n, Duration.ofSeconds(10));
                        assertEquals(LongStream.rangeClosed(1, n).boxed().toList(),
                                items.stream().map(row -> row.get(0)).toList());
                        probe.assertStable(n);
                        if (requested <= rows) {
                            assertEquals(0, subscriber.terminals());
                            assertEquals(1, openPortals(raw, probe.sql()));
                        }
                    }
                    if (total > rows)
                        await(work);
                } finally {
                    subscriber.cancel();
                    await(work);
                }
                assertEquals(expectedReads, reads);
                assertNull(subscriber.failure());
                assertEquals(total > rows ? 1 : 0, subscriber.terminals());
                assertTrue(db.isTransactionActive());
                assertEquals(0, openPortals(raw, probe.sql()));
            }
        });
        // The pool has one slot. A leaked connection would leave this query waiting.
        assertEquals(1, await(pool.query("select 1").execute()).iterator().next().getInteger(0));
    }

    private static long openPortals(SqlConnection connection, String sql) throws Exception {
        var query = connection.preparedQuery("select count(*) from pg_cursors where statement = $1");
        return await(query.execute(Tuple.of(sql))).iterator().next().getLong(0);
    }

    // Observe actual read sizes without replacing the driver's statement, cursor or results.
    private static <T> T trace(Class<T> type, T target, List<Integer> reads) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
            if (target instanceof Cursor && method.getName().equals("read"))
                reads.add((Integer) args[0]);
            var result = method.invoke(target, args);
            if (result instanceof Future<?> future && method.getName().equals("prepare"))
                return future.map(ps -> trace(PreparedStatement.class, (PreparedStatement) ps, reads));
            return result instanceof Cursor cursor ? trace(Cursor.class, cursor, reads) : result;
        }));
    }

    private static List<Long> read(Cursor cursor, int count) throws Exception {
        var keys = new ArrayList<Long>();
        await(cursor.read(count)).forEach(row -> keys.add(row.getLong(0)));
        return keys;
    }

    private void withCursor(int rows, int expected, CursorWork work) throws Exception {
        withProbe(expected, (connection, probe) -> readInTransaction(connection, probe, rows, work));
    }

    private void withProbe(int expected, ProbeWork work) throws Exception {
        var observers = createPool(new PoolOptions().setMaxSize(1));
        try {
            var observer = await(observers.getConnection());
            try (AutoCloseable release = () -> await(observer.close());
                    var probe = new PostgresDemand(new VertxReactiveConnection(observer))) {
                var connection = await(pool.getConnection());
                try (AutoCloseable close = () -> await(connection.close())) {
                    work.run(connection, probe);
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
    private interface ProbeWork {
        void run(SqlConnection connection, PostgresDemand probe) throws Exception;
    }

    @FunctionalInterface
    private interface CursorWork {
        void read(Cursor cursor, PostgresDemand probe) throws Exception;
    }
}
