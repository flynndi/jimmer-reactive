package io.github.flynndi.jimmer.reactive.r2dbc;

import static io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport.await;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.stream.IntStream;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

/** Keep the root statement open while the test issues a second query on the same connection. */
public final class PausedQuery implements AutoCloseable {
    public static final int BATCH = 8;
    public static final int ROWS = 10_000;

    private final ManualSubscriber<ReactiveResultSet.Row> sink = new ManualSubscriber<>();
    private final CompletionStage<Void> closed;
    private int requested;

    public PausedQuery(R2dbcReactiveConnection session, String sql, boolean bind) {
        closed = R2dbcReactiveExecutor.INSTANCE.stream(session, sql, bind ? List.of(ROWS) : List.of(), BATCH, sink);
    }

    public void read(int count) throws InterruptedException {
        requested += count;
        sink.request(count);
        var rows = sink.awaitItems(requested, Duration.ofSeconds(10));
        assertEquals(IntStream.rangeClosed(1, requested).boxed().toList(),
                rows.stream().map(row -> ((Number) row.get(0)).intValue()).toList());
        assertFalse(closed.toCompletableFuture().isDone());
    }

    @Override
    public void close() throws Exception {
        sink.cancel();
        await(closed);
        assertEquals(0, sink.terminals());
        assertEquals(requested, sink.itemCount());
    }
}
