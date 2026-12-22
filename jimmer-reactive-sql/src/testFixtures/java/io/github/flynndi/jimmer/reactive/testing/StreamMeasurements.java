package io.github.flynndi.jimmer.reactive.testing;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.function.Function;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

/** Observe the actual transaction and reader boundaries, without retaining driver rows. */
final class StreamMeasurements implements ReactiveExecutor, ReactiveConnectionManager {

    private final ReactiveConnectionManager transactions;
    private final ReactiveExecutor executor;
    private String listSql;
    private List<Object> listArgs;
    int leases;
    int releases;
    int statements;
    int subscriptions;
    int reads;
    long requested;
    long remaining;
    long peak;
    int mapped;
    int pendingPeak;
    ManualSubscriber<Long> sink;
    int failAt;
    final IllegalStateException mappingFailure = new IllegalStateException("test reader failure");
    CompletableFuture<Throwable> returned;

    StreamMeasurements(ReactiveConnectionManager transactions, ReactiveExecutor executor) {
        this.transactions = transactions;
        this.executor = executor;
    }

    void reset(int failAt) {
        this.failAt = failAt;
        leases = releases = statements = subscriptions = reads = mapped = 0;
        requested = remaining = peak = 0;
        pendingPeak = 0;
        returned = new CompletableFuture<>();
    }

    @Override
    public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
        return transactions.execute(connection -> {
            leases++;
            return work.apply(connection);
        }).whenComplete((ignored, error) -> {
            releases++;
            returned.complete(error);
        });
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(ReactiveConnection db, String sql, List<Object> args) {
        statements++;
        listSql = sql;
        listArgs = args;
        return executor.select(db, sql, args);
    }

    @Override
    public CompletionStage<Void> stream(ReactiveConnection db, String sql, List<Object> args, int batch,
            Flow.Subscriber<? super ReactiveResultSet.Row> downstream) {
        statements++;
        assertEquals(listSql, sql);
        assertEquals(listArgs, args);
        return executor.stream(db, sql, args, batch, new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription upstream) {
                subscriptions++;
                downstream.onSubscribe(new Flow.Subscription() {
                    @Override
                    public void request(long n) {
                        assertEquals(0L, remaining, "overlapping batches");
                        assertTrue(n > 0 && n <= batch);
                        remaining = n;
                        requested += n;
                        peak = Math.max(peak, n);
                        reads++;
                        upstream.request(n);
                    }

                    @Override
                    public void cancel() {
                        upstream.cancel();
                    }
                });
            }

            @Override
            public void onNext(ReactiveResultSet.Row row) {
                assertTrue(remaining-- > 0, "driver overproduction");
                ReactiveResultSet.Row measured = index -> {
                    mapped++;
                    pendingPeak = Math.max(pendingPeak, mapped - sink.itemCount());
                    if (mapped == failAt)
                        throw mappingFailure;
                    return row.get(index);
                };
                downstream.onNext(measured);
            }

            @Override
            public void onError(Throwable failure) {
                downstream.onError(failure);
            }

            @Override
            public void onComplete() {
                downstream.onComplete();
            }
        });
    }
}
