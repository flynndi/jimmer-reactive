package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.testing.PostgresDemand;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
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

    @ParameterizedTest(name = "bound, batch={0}, rows={1}")
    @CsvSource({ "8, 10000", "8, 100000", "128, 10000", "128, 100000" })
    void oneBindingDoesNotNeedAnotherFetchForThreeRows(int batch, int rows, TestReporter report) throws Exception {
        measure(factory, true, rows, batch, true, batch, report);
    }

    @ParameterizedTest(name = "unbound, batch={0}, rows={1}")
    @CsvSource({ "8, 10000", "8, 100000", "128, 10000", "128, 100000" })
    void unboundSqlAlsoPrefetchesTheResultWindow(int batch, int rows, TestReporter report) throws Exception {
        // PostgresqlStatement.windowUntil prefetches messages, then one Result and three
        // delivered rows replenish demand. Allow a full Execute in flight at the boundary.
        int budget = Queues.SMALL_BUFFER_SIZE + 1 + 3 + batch;
        assertTrue(budget < rows);
        measure(factory, true, rows, batch, false, budget, report);
    }

    @Test
    void zeroFetchSizeReadsEverything(TestReporter report) throws Exception {
        measure(factory, true, 10_000, 0, true, 10_000, report);
    }

    @ParameterizedTest(name = "compatibilityMode, transaction={0}")
    @ValueSource(booleans = { false, true })
    void compatibilityModeNeedsATransactionForCursors(boolean transaction, TestReporter report) throws Exception {
        var compatible = ConnectionFactories.get("r2dbc:" + NativeDatabases.POSTGRES + "?compatibilityMode=true");
        measure(compatible, transaction, 10_000, 8, true, transaction ? 8 : 10_000, report);
    }

    private void measure(ConnectionFactory source, boolean transaction, int rows, int batch, boolean bind,
            int budget, TestReporter report) throws Exception {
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

    private static void assertReusable(Connection raw) throws Exception {
        var result = Flux.from(raw.createStatement("select 1").execute())
                .concatMap(rows -> rows.map((row, metadata) -> row.get(0, Integer.class))).single();
        assertEquals(1, await(result.toFuture()));
    }
}
