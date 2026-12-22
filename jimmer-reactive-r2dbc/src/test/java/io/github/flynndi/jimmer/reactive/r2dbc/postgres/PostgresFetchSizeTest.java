package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.r2dbc.PausedQuery;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.testing.PostgresDemand;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Result;
import io.r2dbc.spi.Row;
import io.r2dbc.spi.RowMetadata;
import io.r2dbc.spi.Statement;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.concurrent.Queues;

class PostgresFetchSizeTest extends PostgresTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private final ManualSubscriber<Long> sink = new ManualSubscriber<>();
    private final List<String> signals = new CopyOnWriteArrayList<>();
    private final AtomicInteger mapped = new AtomicInteger();

    @ParameterizedTest(name = "queued, bound={0}, compatibilityMode={1}")
    @CsvSource({ "true,false", "false,false", "true,true", "false,true" })
    void secondStatementWaitsForRootPortalClose(boolean bind, boolean compatible, TestReporter report) throws Exception {
        var source = compatible ? compatibleFactory() : factory;
        var raw = await(Mono.from(source.create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture());
                var probe = new PostgresDemand(db)) {
            var session = new R2dbcReactiveConnection(raw);
            await(Mono.from(raw.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(raw.rollbackTransaction()).toFuture())) {
                var id = await(session.select("select pg_backend_pid(), txid_current()", List.of())).rows().getFirst();
                String sql = bind ? probe.sql() : probe.sql(PausedQuery.ROWS);
                int batch = PausedQuery.BATCH;
                int budget = bind ? batch : unboundBudget(batch);
                CompletableFuture<ReactiveResultSet> second;
                long first;
                long resumed;
                try (var root = new PausedQuery(session, sql, bind)) {
                    root.read(1);
                    first = probe.awaitStable(1, budget);
                    // ReactorNettyClient serializes conversations. Waiting for this statement
                    // before requesting more rows would stall the root exchange indefinitely.
                    second = session.select(
                            "select pg_backend_pid(), txid_current(), count(*) from pg_cursors where statement = $1",
                            List.of(sql)).toCompletableFuture();
                    probe.assertStable(first);
                    assertFalse(second.isDone());
                    root.read(batch);
                    resumed = probe.awaitStable(batch + 1, budget + batch);
                    assertFalse(second.isDone());
                }
                var result = await(second).rows().getFirst();
                assertEquals(id.get(0), result.get(0));
                assertEquals(id.get(1), result.get(1));
                assertEquals(0L, result.get(2), "The queued SQL ran only after the root portal closed");
                assertTrue(session.isTransactionActive());
                long after = probe.awaitStable(resumed, bind ? budget + batch : resumed + batch);
                report.publishEntry("Paused / resumed / cancelled", first + " / " + resumed + " / " + after);
            }
            assertReusable(raw);
        }
    }

    @ParameterizedTest(name = "bound, batch={0}, rows={1}")
    @CsvSource({ "8, 10000", "8, 100000", "128, 10000", "128, 100000" })
    void oneBindingDoesNotNeedAnotherFetchForThreeRows(int batch, int rows, TestReporter report) throws Exception {
        measure(factory, true, rows, batch, true, batch, report);
    }

    @ParameterizedTest(name = "unbound, batch={0}, rows={1}")
    @CsvSource({ "8, 10000", "8, 100000", "128, 10000", "128, 100000" })
    void unboundSqlAlsoPrefetchesTheResultWindow(int batch, int rows, TestReporter report) throws Exception {
        measure(factory, true, rows, batch, false, unboundBudget(batch), report);
    }

    private static int unboundBudget(int batch) {
        // PostgresqlStatement.windowUntil prefetches messages, then one Result and three
        // delivered rows replenish demand. Allow a full Execute in flight at the boundary.
        return Queues.SMALL_BUFFER_SIZE + 1 + 3 + batch;
    }

    @Test
    void zeroFetchSizeReadsEverything(TestReporter report) throws Exception {
        measure(factory, true, 10_000, 0, true, 10_000, report);
    }

    @ParameterizedTest(name = "compatibilityMode, transaction={0}")
    @ValueSource(booleans = { false, true })
    void compatibilityModeNeedsATransactionForCursors(boolean transaction, TestReporter report) throws Exception {
        measure(compatibleFactory(), transaction, 10_000, 8, true, transaction ? 8 : 10_000, report);
    }

    private static ConnectionFactory compatibleFactory() {
        return ConnectionFactories.get("r2dbc:" + NativeDatabases.POSTGRES + "?compatibilityMode=true");
    }

    private void measure(ConnectionFactory source, boolean transaction, int rows, int batch, boolean bind,
            int budget, TestReporter report) throws Exception {
        if (!bind)
            assertTrue(budget < rows);
        // The connection opened by PostgresTestSupport observes the query on another session.
        try (var probe = new PostgresDemand(db)) {
            var raw = await(Mono.from(source.create()).toFuture());
            try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture())) {
                if (transaction)
                    await(Mono.from(raw.beginTransaction()).toFuture());
                long paused;
                try {
                    Statement statement = raw.createStatement(bind ? probe.sql() : probe.sql(rows)).fetchSize(batch);
                    if (bind)
                        statement.bind(0, rows);
                    paused = readThree(statement, probe, budget, report);
                } finally {
                    if (transaction)
                        await(Mono.from(raw.rollbackTransaction()).toFuture());
                }
                assertReusable(raw);
                // Cancellation can race one more Execute while the driver drains the portal.
                long after = probe.awaitStable(paused, bind ? budget : paused + batch);
                report.publishEntry("PG after cancel", Long.toString(after));
                report.publishEntry("Result.map", signals + ", mapped=" + mapped);
                assertEquals(List.of("subscribe", "request 2", "request 1", "cancel"), signals);
                assertEquals(3, mapped.get());
                assertEquals(List.of(1L, 2L, 3L), sink.awaitItems(3, Duration.ZERO));
                assertEquals(0, sink.terminals());
                if (budget == rows)
                    assertEquals(rows, paused, "The full-fetch control must expose a complete read");
            }
        }
    }

    private long readThree(Statement statement, PostgresDemand probe, long budget, TestReporter report)
            throws Exception {
        var rows = Flux.from(statement.execute())
                .doOnSubscribe(ignored -> signals.add("subscribe"))
                .concatMap(result -> Flux.from(result.map((row, metadata) -> {
                    mapped.incrementAndGet();
                    return row.get(0, Long.class);
                })).doOnRequest(n -> signals.add("request " + n)).doOnCancel(() -> signals.add("cancel")), 1);
        JdkFlowAdapter.publisherToFlowPublisher(rows).subscribe(sink);
        try {
            long initial = probe.awaitStable(0, budget);
            assertEquals(List.of(), sink.awaitItems(0, Duration.ZERO));
            assertEquals(List.of("subscribe"), signals);
            assertEquals(0, mapped.get());
            sink.request(2);
            assertEquals(List.of(1L, 2L), sink.awaitItems(2, TIMEOUT));
            long first = probe.awaitStable(2, budget);
            assertEquals(2, mapped.get());
            sink.request(1);
            assertEquals(List.of(1L, 2L, 3L), sink.awaitItems(3, TIMEOUT));
            long paused = probe.awaitStable(3, budget);
            report.publishEntry("PG before request / after 2 / after 3", initial + " / " + first + " / " + paused);
            return paused;
        } finally {
            sink.cancel();
        }
    }

    @ParameterizedTest(name = "SPI bound={0}, batch={1}, rows={2}")
    @CsvSource({
            "true, 8, 10000", "true, 8, 100000", "true, 128, 10000", "true, 128, 100000",
            "false, 8, 10000", "false, 8, 100000", "false, 128, 10000", "false, 128, 100000"
    })
    void streamingDefersTheDriverAndBoundsPrefetch(boolean bind, int batch, int rows, TestReporter report)
            throws Exception {
        measureStream(factory, bind, batch, rows, report);
    }

    @Test
    void streamingWithCompatibilityModeUsesCursorsInsideTransactions(TestReporter report) throws Exception {
        measureStream(compatibleFactory(), true, 8, 10_000, report);
    }

    @Test
    void streamingRejectsTheAutoCommitFullFetchPath() throws Exception {
        var raw = await(Mono.from(compatibleFactory().create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture());
                var probe = new PostgresDemand(db)) {
            var work = R2dbcReactiveExecutor.INSTANCE.stream(new R2dbcReactiveConnection(raw),
                    probe.sql(), List.of(10_000), 8, new ManualSubscriber<>());
            assertInstanceOf(IllegalStateException.class, assertThrows(ExecutionException.class, () -> await(work)).getCause());
            probe.assertStable(0);
            assertReusable(raw);
        }
    }

    private void measureStream(ConnectionFactory source, boolean bind, int batch, int rows, TestReporter report)
            throws Exception {
        int budget = bind ? batch : unboundBudget(batch);
        assertTrue(budget < rows);
        var raw = await(Mono.from(source.create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture());
                var probe = new PostgresDemand(db)) {
            var subscriber = new ManualSubscriber<ReactiveResultSet.Row>();
            String sql = bind ? probe.sql() : probe.sql(rows);
            var session = new R2dbcReactiveConnection(trace(Connection.class, raw, sql));
            await(Mono.from(raw.beginTransaction()).toFuture());
            long paused;
            try (AutoCloseable rollback = () -> await(Mono.from(raw.rollbackTransaction()).toFuture())) {
                var work = R2dbcReactiveExecutor.INSTANCE.stream(session, sql, bind ? List.of(rows) : List.of(),
                        batch, subscriber);
                try {
                    probe.assertStable(0);
                    assertEquals(List.of(), signals);
                    assertEquals(0, mapped.get());
                    subscriber.request(2);
                    assertEquals(List.of(1L, 2L), keys(subscriber.awaitItems(2, TIMEOUT)));
                    long first = probe.awaitStable(2, budget);
                    assertEquals(2, mapped.get());
                    subscriber.request(1);
                    assertEquals(List.of(1L, 2L, 3L), keys(subscriber.awaitItems(3, TIMEOUT)));
                    paused = probe.awaitStable(3, budget);
                    report.publishEntry("SPI before request / after 2 / after 3", "0 / " + first + " / " + paused);
                } finally {
                    subscriber.cancel();
                    await(work);
                }
                // Inspect this very session before rollback could close the portal for us.
                assertTrue(session.isTransactionActive());
                var portals = await(session.select("select count(*) from pg_cursors where statement = $1", List.of(sql)));
                assertEquals(0L, portals.rows().getFirst().get(0));
                assertTrue(session.isTransactionActive());
            }
            assertReusable(raw);
            long after = probe.awaitStable(paused, bind ? budget : paused + batch);
            report.publishEntry("SPI after cancel", Long.toString(after));
            assertEquals(List.of("request 2", "request 1", "cancel"), signals);
            assertEquals(3, mapped.get());
            assertEquals(List.of(1L, 2L, 3L), keys(subscriber.awaitItems(3, Duration.ZERO)));
            assertEquals(0, subscriber.terminals());
        }
    }

    private static List<Long> keys(List<ReactiveResultSet.Row> rows) {
        return rows.stream().map(row -> (Long) row.get(0)).toList();
    }

    // Trace the real Result.map callback, independently of how many rows reach the subscriber.
    private <T> T trace(Class<T> type, T target, String sql) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
            if (target instanceof Statement statement && method.getName().equals("execute"))
                return Flux.from(statement.execute()).map(result -> trace(Result.class, result, sql));
            if (target instanceof Result result && method.getName().equals("map")) {
                @SuppressWarnings("unchecked")
                var mapper = (BiFunction<Row, RowMetadata, ?>) args[0];
                return Flux.from(result.map((row, metadata) -> {
                    mapped.incrementAndGet();
                    return mapper.apply(row, metadata);
                })).doOnRequest(n -> signals.add("request " + n)).doOnCancel(() -> signals.add("cancel"));
            }
            var value = method.invoke(target, args);
            if (value == target)
                return proxy;
            if (value instanceof Statement statement && (target instanceof Statement || sql.equals(args[0])))
                return trace(Statement.class, statement, sql);
            return value;
        }));
    }

    private static void assertReusable(Connection raw) throws Exception {
        var result = Flux.from(raw.createStatement("select 1").execute())
                .concatMap(rows -> rows.map((row, metadata) -> row.get(0, Integer.class))).single();
        assertEquals(1, await(result.toFuture()));
    }
}
