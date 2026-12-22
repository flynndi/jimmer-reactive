package io.github.flynndi.jimmer.reactive.r2dbc;

import static io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport.await;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.TestReporter;

import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.MySqlDemand;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactoryOptions;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public final class MySqlFetchSizeProbe {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final int BATCH = 8;

    public static void measure(ConnectionFactoryOptions options, boolean bind, boolean prepared, boolean cursor,
            TestReporter report) throws Exception {
        var raw = await(Mono.from(ConnectionFactories.get(options).create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture())) {
            var db = new R2dbcReactiveConnection(raw);
            await(Mono.from(raw.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(raw.rollbackTransaction()).toFuture())) {
                var failure = assertThrows(ExecutionException.class,
                        () -> await(db.stream("select 1", List.of(), BATCH, new ManualSubscriber<>())));
                assertInstanceOf(UnsupportedOperationException.class, failure.getCause());

                var before = MySqlDemand.status(db);
                readThree(raw, bind);
                var delta = MySqlDemand.status(db).since(before);
                report.publishEntry("traffic through cancellation", delta.toString());
                assertEquals(prepared ? 1 : 0, delta.executes(), delta::toString);
                if (cursor)
                    assertTrue(delta.fetches() >= MySqlDemand.ROWS / BATCH, delta::toString);
                else
                    assertEquals(0, delta.fetches(), delta::toString);
                assertTrue(delta.bytes() >= MySqlDemand.ROWS * MySqlDemand.WIDTH, delta::toString);
                assertTrue(db.isTransactionActive());
            }
            assertEquals(1, await(db.select("select 1", List.of())).rows().size());
        }
    }

    private static void readThree(Connection raw, boolean bind) throws Exception {
        var statement = raw.createStatement(MySqlDemand.sql(bind)).fetchSize(BATCH);
        if (bind)
            statement.bind(0, MySqlDemand.ROWS);
        var mapped = new AtomicInteger();
        var rows = Flux.from(statement.execute())
                .concatMap(result -> result.map((row, metadata) -> {
                    mapped.incrementAndGet();
                    return row.get(0, Integer.class);
                }), 1);
        var sink = new ManualSubscriber<Integer>();
        JdkFlowAdapter.publisherToFlowPublisher(rows).subscribe(sink);
        try {
            sink.request(2);
            assertEquals(List.of(1, 2), sink.awaitItems(2, TIMEOUT));
            sink.request(1);
            assertEquals(List.of(1, 2, 3), sink.awaitItems(3, TIMEOUT));
        } finally {
            sink.cancel();
        }
        assertEquals(3, mapped.get());
        assertEquals(0, sink.terminals());
    }

    private MySqlFetchSizeProbe() {
    }
}
