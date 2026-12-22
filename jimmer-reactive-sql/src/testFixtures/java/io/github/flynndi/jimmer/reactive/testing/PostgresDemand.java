package io.github.flynndi.jimmer.reactive.testing;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;

/** Counts projection evaluations, independently of the transaction running generate_series. */
public final class PostgresDemand implements AutoCloseable {

    private final ReactiveConnection observer;
    private final String sequence = "jr_demand_" + UUID.randomUUID().toString().replace("-", "");
    private final List<Long> trace = new ArrayList<>();

    public PostgresDemand(ReactiveConnection observer) throws Exception {
        this.observer = observer;
        execute("create sequence " + sequence + " cache 1");
    }

    public String sql() {
        return "select " + nextValue() + " as n from generate_series(1, $1)";
    }

    String nextValue() {
        return "nextval('" + sequence + "')";
    }

    void reset() throws Exception {
        observer.select("select setval('" + sequence + "', 1, false)", List.of())
                .toCompletableFuture().get(10, TimeUnit.SECONDS);
        trace.clear();
    }

    public String sql(int rows) {
        return sql().replace("$1", Integer.toString(rows));
    }

    public void assertStable(long expected) throws Exception {
        awaitStable(expected, expected);
    }

    /** Wait for the lower bound and a quiet interval, failing immediately on over-fetch. */
    public long awaitStable(long min, long max) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        long lastChange = 0;
        long previous = -1;
        while (System.nanoTime() < deadline) {
            long count = count();
            long now = System.nanoTime();
            if (count != previous) {
                trace.add(count);
                assertTrue(count <= max, () -> "Expected at most " + max + " evaluations, observed " + trace);
                previous = count;
                lastChange = now;
            } else if (count >= min && now - lastChange >= TimeUnit.MILLISECONDS.toNanos(100)) {
                return count;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        throw new AssertionError("Expected stable evaluations in [" + min + ", " + max + "], observed " + trace);
    }

    private long count() throws Exception {
        var sql = "select case when is_called then last_value else 0 end from " + sequence;
        var result = observer.select(sql, List.of()).toCompletableFuture().get(10, TimeUnit.SECONDS);
        return ((Number) result.rows().getFirst().get(0)).longValue();
    }

    private void execute(String sql) throws Exception {
        observer.update(sql, List.of()).toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    @Override
    public void close() throws Exception {
        execute("drop sequence " + sequence);
    }
}
