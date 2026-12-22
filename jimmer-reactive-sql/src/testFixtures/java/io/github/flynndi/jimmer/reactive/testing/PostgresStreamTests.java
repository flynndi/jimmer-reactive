package io.github.flynndi.jimmer.reactive.testing;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.babyfish.jimmer.sql.model.DatabaseItemTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.TestReporter;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;

/** Run one ordered ORM projection on the real single-slot pool and observe it from another session. */
public final class PostgresStreamTests {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    public static final int BATCH = 128;

    private PostgresStreamTests() {
    }

    public static void verify(int rows, ReactiveConnection observer, ReactiveConnectionManager transactions,
            Dialect dialect, ReactiveExecutor executor, TestReporter report) throws Exception {
        var tables = new DatabaseTables(DatabaseProduct.POSTGRESQL);
        var metrics = new StreamMeasurements(transactions, executor);
        var client = ReactiveJSqlClient.newBuilder().setDialect(dialect).setDatabaseNamingStrategy(tables)
                .setEntityManager(new EntityManager(DatabaseItem.class)).setConnectionManager(metrics)
                .setExecutor(metrics).build();
        await(observer.update("create table " + tables.items + "(id bigint primary key)", List.of()));
        try (AutoCloseable drop = () -> await(observer.update("drop table " + tables.items, List.of()));
                var probe = new PostgresDemand(observer)) {
            await(observer.update("insert into " + tables.items + " select generate_series(1, " + rows + ")", List.of()));
            var table = DatabaseItemTable.$;
            // Project the ID and count evaluations without changing the value, width or order.
            var id = Expression.numeric().sql(Long.class, "%e + 0 * " + probe.nextValue(), table.id());
            var query = client.createQuery(table).where(table.id().le((long) rows)).orderBy(table.id()).select(id);
            metrics.reset(0);
            var expected = await(query.execute());
            assertEquals(rows, expected.size());
            assertEquals(1, metrics.statements);
            probe.assertStable(rows);
            var publisher = query.stream(BATCH);
            for (var mode : Mode.values()) {
                if (rows == 0 && mode == Mode.FAIL)
                    continue;
                int repetitions = rows == 100_000 && mode == Mode.CANCEL ? 5 : 1;
                for (int i = 0; i < repetitions; i++) {
                    probe.reset();
                    metrics.reset(mode == Mode.FAIL ? Math.min(rows, 3) : 0);
                    run(mode, publisher, expected, metrics, probe, report);
                }
            }
        }
    }

    private enum Mode {
        FULL,
        RESUME,
        CANCEL,
        FAIL
    }

    private static void run(Mode mode, Flow.Publisher<Long> publisher, List<Long> expected,
            StreamMeasurements metrics, PostgresDemand probe, TestReporter report) throws Exception {
        int rows = expected.size();
        var sink = new ManualSubscriber<Long>();
        metrics.sink = sink;
        publisher.subscribe(sink);
        assertEquals(0, metrics.leases);
        assertEquals(0, metrics.statements);
        if (mode == Mode.CANCEL && rows < 2) {
            sink.cancel();
            assertEquals(0, metrics.leases);
            probe.assertStable(0);
            return;
        }
        int pause = Math.min(3, rows - 1);
        boolean cancel = mode == Mode.CANCEL;
        try {
            if ((mode == Mode.RESUME || cancel) && pause > 0) {
                sink.request(1);
                sink.awaitItems(1, TIMEOUT);
                probe.awaitStable(1, Math.min(BATCH, rows));
                assertEquals(1, metrics.mapped);
                if (pause > 1)
                    sink.request(pause - 1);
                assertEquals(expected.subList(0, pause), sink.awaitItems(pause, TIMEOUT));
                long paused = probe.awaitStable(pause, Math.min(BATCH, rows));
                assertEquals(pause, metrics.mapped);
                assertEquals(pause, sink.itemCount());
                assertEquals(0, metrics.releases);
                report.publishEntry(mode + " paused PG", Long.toString(paused));
            }
            if (!cancel) {
                sink.request(Long.MAX_VALUE);
                sink.awaitTerminal(TIMEOUT);
            }
        } finally {
            if (sink.terminals() == 0)
                sink.cancel();
        }
        if (cancel) {
            var failure = await(metrics.returned);
            while (failure instanceof CompletionException)
                failure = failure.getCause();
            assertInstanceOf(CancellationException.class, failure);
            assertEquals(0, failure.getSuppressed().length);
        }

        assertEquals(1, metrics.leases);
        assertEquals(1, metrics.releases);
        assertEquals(1, metrics.statements);
        assertEquals(1, metrics.subscriptions);
        assertEquals(cancel ? 0 : 1, sink.terminals());
        int delivered = cancel ? pause : mode == Mode.FAIL ? metrics.failAt - 1 : rows;
        if (mode == Mode.FAIL)
            assertSame(metrics.mappingFailure, sink.failure());
        else
            assertNull(sink.failure());
        assertEquals(delivered, sink.itemCount());
        assertEquals(expected.subList(0, delivered), sink.awaitItems(delivered, TIMEOUT));
        assertEquals(mode == Mode.FAIL ? metrics.failAt : delivered, metrics.mapped);
        assertEquals(cancel ? Math.max(1, pause - 1) : BATCH, metrics.peak);
        assertEquals(rows == 0 ? 0 : 1, metrics.pendingPeak);
        long evaluated = probe.awaitStable(metrics.mapped, cancel || mode == Mode.FAIL ? Math.min(rows, BATCH) : rows);
        report.publishEntry(mode.name(), "requested=" + sink.requested() + ", pulls=" + metrics.reads +
                ", driver demand=" + metrics.requested + ", peak=" + metrics.peak + ", mapped=" + metrics.mapped +
                ", pending peak=" + metrics.pendingPeak + ", delivered=" + delivered + ", PG=" + evaluated);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }
}
