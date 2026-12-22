package io.github.flynndi.jimmer.reactive.impl;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.function.Function;

import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.jspecify.annotations.Nullable;
import org.slf4j.LoggerFactory;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

/** One downstream subscription, one driver subscription, at most one batch outstanding. */
final class QuerySubscription<R> implements Flow.Subscription, Flow.Subscriber<ReactiveResultSet.Row> {

    private final Flow.Subscriber<? super R> downstream;
    private final int batchSize;
    private final Function<QuerySubscription<R>, CompletionStage<Void>> start;

    private Flow.Subscription upstream;
    private QueryPlan<R> plan;
    private Function<ReactiveResultSet.Row, List<?>> decode;
    private @Nullable Executor batchExecutor;
    private @Nullable Function<List<?>, CompletionStage<List<?>>> resolve;
    private @Nullable List<Object> batch;
    private @Nullable CompletableFuture<Void> idle;
    private boolean eof;
    private long pending;
    private int outstanding;
    private boolean started;
    private boolean draining;
    private boolean emitting;
    private boolean cancelled;
    private boolean ended;
    private volatile Throwable failure;

    QuerySubscription(Flow.Subscriber<? super R> downstream, int batchSize,
            Function<QuerySubscription<R>, CompletionStage<Void>> start) {
        this.downstream = downstream;
        this.batchSize = batchSize;
        this.start = start;
    }

    @Override
    public void request(long n) {
        boolean first;
        synchronized (this) {
            if (stopped())
                return;
            first = !started;
            started = true;
            if (n <= 0) {
                failure = new IllegalArgumentException("Demand must be positive");
            } else {
                pending = n > Long.MAX_VALUE - pending ? Long.MAX_VALUE : pending + n;
            }
        }
        if (!first) {
            drain();
        } else if (n <= 0) {
            finish(null, failure);
        } else {
            try {
                start.apply(this).whenComplete(this::finish);
            } catch (Throwable error) {
                finish(null, error);
            }
        }
    }

    @Override
    public void cancel() {
        synchronized (this) {
            cancelled = true;
        }
        drain();
    }

    synchronized boolean stopped() {
        return cancelled || failure != null || ended;
    }

    synchronized boolean isCancelled() {
        return cancelled;
    }

    void abort(Throwable error) {
        synchronized (this) {
            if (stopped())
                return;
            failure = error;
        }
        drain();
    }

    void resolveBatches(Executor executor, Function<List<?>, CompletionStage<List<?>>> resolve) {
        this.batchExecutor = executor;
        this.resolve = resolve;
    }

    CompletionStage<Void> read(StatementExecution statements, QueryPlan<R> plan,
            Function<ReactiveResultSet.Row, List<?>> decode) {
        if (failure != null)
            return CompletableFuture.failedFuture(failure);
        if (isCancelled())
            return CompletableFuture.completedFuture(null);
        this.plan = plan;
        this.decode = decode;
        return statements.stream(plan, batchSize, this)
                .handle((ignored, error) -> afterClose(error)).thenCompose(Function.identity());
    }

    // EOF and even driver close can arrive while a full or short final batch is resolving.
    // Keep the lease until both operations have settled, including on cancellation.
    private CompletionStage<Void> afterClose(Throwable error) {
        synchronized (this) {
            // A transaction owner can cancel the driver before cancellation reaches this subscriber.
            if (!eof && !stopped()) {
                if (error == null)
                    cancelled = true;
                else
                    failure = FailureTranslation.unwrap(error);
            }
            if (emitting) {
                idle = new CompletableFuture<>();
                return idle.thenCompose(ignored -> result(error));
            }
            batch = null;
        }
        return result(error);
    }

    private CompletionStage<Void> result(Throwable error) {
        if (error == null && failure == null)
            return CompletableFuture.completedFuture(null);
        var primary = failure;
        if (primary == null)
            return CompletableFuture.failedFuture(error);
        if (error != null) {
            var cleanup = FailureTranslation.unwrap(error);
            if (cleanup != primary)
                primary.addSuppressed(cleanup);
        }
        return CompletableFuture.failedFuture(primary);
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        boolean accept;
        synchronized (this) {
            accept = upstream == null && !ended;
            if (accept)
                upstream = Objects.requireNonNull(subscription);
        }
        if (accept)
            drain();
        else
            subscription.cancel();
    }

    @Override
    public void onNext(ReactiveResultSet.Row row) {
        int remaining;
        synchronized (this) {
            if (stopped() || eof)
                return;
            if (outstanding == 0) {
                failure = new IllegalStateException("The driver emitted a row without demand");
                remaining = -1;
            } else {
                remaining = --outstanding;
                emitting = true;
            }
        }
        if (remaining < 0) {
            // A previous batch may still own the delivery slot.
            drain();
            return;
        }
        try {
            if (!stopped()) {
                var values = decode.apply(row);
                if (resolve == null) {
                    emit(values);
                } else {
                    if (batch == null)
                        batch = new ArrayList<>();
                    batch.add(values.getFirst());
                    if (remaining == 0) {
                        resolveBatch();
                        return;
                    }
                }
            }
        } catch (Throwable error) {
            abort(error);
        }
        resume();
    }

    private void resolveBatch() {
        var rows = batch;
        batch = null;
        try {
            resolve.apply(rows).whenCompleteAsync((values, error) -> {
                if (error == null)
                    emit(values);
            }, batchExecutor).whenComplete((ignored, error) -> {
                if (error != null)
                    abort(FailureTranslation.unwrap(error));
                resume();
            });
        } catch (Throwable error) {
            abort(error);
            resume();
        }
    }

    private void emit(List<?> rows) {
        if (stopped())
            return;
        for (R value : QueryRows.finish(plan, rows)) {
            if (stopped())
                return;
            if (value == null)
                throw new IllegalStateException("Cannot stream a NULL element. Select a tuple or use execute()");
            downstream.onNext(value);
        }
    }

    private void resume() {
        CompletableFuture<Void> waiting;
        synchronized (this) {
            emitting = false;
            waiting = idle;
            idle = null;
        }
        if (waiting != null)
            waiting.complete(null);
        else
            drain();
    }

    // Neither driver nor application code runs under the monitor. A synchronous driver or a
    // reentrant request from onNext only changes the counters for the active loop.
    private void drain() {
        synchronized (this) {
            if (draining || emitting || upstream == null || ended || eof)
                return;
            draining = true;
        }
        for (;;) {
            int count;
            Flow.Subscription driver;
            synchronized (this) {
                driver = upstream;
                if (ended || eof || emitting) {
                    draining = false;
                    return;
                }
                if (cancelled || failure != null) {
                    ended = true;
                    count = 0;
                } else if (pending != 0 && outstanding == 0) {
                    count = (int) Math.min(pending, batchSize);
                    if (pending != Long.MAX_VALUE)
                        pending -= count;
                    outstanding = count;
                } else {
                    draining = false;
                    return;
                }
            }
            if (count == 0) {
                try {
                    driver.cancel();
                } catch (Throwable error) {
                    // A broken driver still owns cleanup. Never release its lease here.
                    LoggerFactory.getLogger(ReactiveExecutor.class).warn("Driver cancellation failed", error);
                }
                return;
            }
            try {
                driver.request(count);
            } catch (Throwable error) {
                abort(error);
            }
        }
    }

    @Override
    public synchronized void onError(Throwable error) {
        if (!stopped())
            failure = error;
        ended = true;
    }

    @Override
    public void onComplete() {
        synchronized (this) {
            eof = true;
            if (stopped() || batch == null)
                return;
            emitting = true;
        }
        resolveBatch();
    }

    // Only the connection manager knows when both driver cleanup and release have finished.
    private void finish(Void ignored, Throwable error) {
        boolean silent;
        synchronized (this) {
            error = error == null ? failure : FailureTranslation.unwrap(error);
            silent = cancelled;
            ended = true;
            resolve = null;
            batchExecutor = null;
            batch = null;
        }
        if (silent) {
            if (error != null && (!(error instanceof CancellationException) || error.getSuppressed().length != 0))
                LoggerFactory.getLogger(ReactiveExecutor.class).warn("Cancelled query cleanup failed", error);
        } else if (error == null) {
            downstream.onComplete();
        } else {
            downstream.onError(error);
        }
    }
}
