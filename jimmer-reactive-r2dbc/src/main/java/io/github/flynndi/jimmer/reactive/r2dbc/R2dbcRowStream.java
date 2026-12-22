package io.github.flynndi.jimmer.reactive.r2dbc;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet.Row;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Operators;
import reactor.core.publisher.SignalType;

/** PostgreSQL may prefetch a result window on subscribe, even without row demand. */
final class R2dbcRowStream implements Flow.Subscription, Flow.Subscriber<Row> {

    private enum Phase {
        SUBSCRIBING,
        WAITING_FOR_DEMAND,
        RUNNING,
        FINISHED
    }

    private final Flow.Publisher<Row> rows;
    private final Flow.Subscriber<? super Row> downstream;
    private final Function<@Nullable Throwable, Mono<Void>> afterCancel;
    private final CompletableFuture<Void> closed = new CompletableFuture<>();

    private Flow.@Nullable Subscription upstream;
    private long pending;
    private Phase phase = Phase.SUBSCRIBING;
    private volatile @Nullable SignalType terminal;
    private @Nullable Throwable failure;

    R2dbcRowStream(Flux<Row> rows, Flow.Subscriber<? super Row> downstream,
            Function<@Nullable Throwable, Mono<Void>> afterCancel) {
        this.rows = JdkFlowAdapter.publisherToFlowPublisher(rows);
        this.downstream = downstream;
        this.afterCancel = afterCancel;
    }

    CompletionStage<Void> subscribe() {
        try {
            downstream.onSubscribe(this);
        } catch (Throwable error) {
            closed.completeExceptionally(error);
            return closed.minimalCompletionStage();
        }
        subscribed(Phase.WAITING_FOR_DEMAND);
        return closed.minimalCompletionStage();
    }

    @Override
    public void request(long n) {
        if (n <= 0) {
            onError(new IllegalArgumentException("Demand must be positive"));
            return;
        }
        synchronized (this) {
            if (terminal != null)
                return;
            pending = Operators.addCap(pending, n);
        }
        advance();
    }

    @Override
    public void cancel() {
        stop(SignalType.CANCEL, null);
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        synchronized (this) {
            upstream = subscription;
        }
        advance();
    }

    // Defer reentrant demand until downstream.onSubscribe returns, and concurrent cancellation
    // until the driver has registered its exchange. Never call application or driver code under lock.
    private void subscribed(Phase next) {
        synchronized (this) {
            phase = next;
        }
        advance();
    }

    private void advance() {
        Flow.Subscription driver;
        long count;
        SignalType end;
        synchronized (this) {
            if (phase == Phase.FINISHED || phase == Phase.SUBSCRIBING ||
                    (phase == Phase.RUNNING && upstream == null))
                return;
            driver = upstream;
            count = pending;
            end = terminal;
            if (end != null) {
                phase = Phase.FINISHED;
            } else if (count == 0) {
                return;
            } else if (driver == null) {
                phase = Phase.SUBSCRIBING;
            } else {
                pending = 0;
            }
        }
        if (end != null) {
            if (driver != null && end != SignalType.ON_COMPLETE)
                cancelAndDrain(driver);
            else
                finish(null);
        } else if (driver == null) {
            startDriver();
        } else if (terminal == null) {
            try {
                driver.request(count);
            } catch (Throwable error) {
                onError(error);
            }
        }
    }

    private void startDriver() {
        try {
            rows.subscribe(this);
        } catch (Throwable error) {
            if (upstream == null) {
                closed.completeExceptionally(error);
                return;
            }
            onError(error);
        }
        subscribed(Phase.RUNNING);
    }

    // A failed Result.map may have cancelled the portal just like an explicit cancel.
    private void cancelAndDrain(Flow.Subscription driver) {
        try {
            driver.cancel();
            afterCancel.apply(failure).subscribe(null, this::finish, () -> finish(null));
        } catch (Throwable error) {
            finish(error);
        }
    }

    @Override
    public void onNext(Row row) {
        if (terminal == null) {
            try {
                downstream.onNext(row);
            } catch (Throwable error) {
                onError(error);
            }
        }
    }

    @Override
    public void onError(Throwable error) {
        stop(SignalType.ON_ERROR, error);
    }

    @Override
    public void onComplete() {
        stop(SignalType.ON_COMPLETE, null);
    }

    private void stop(SignalType signal, @Nullable Throwable error) {
        synchronized (this) {
            if (terminal != null)
                return;
            failure = error;
            terminal = signal;
        }
        advance();
    }

    private void finish(@Nullable Throwable cleanup) {
        var error = merge(failure, cleanup);
        try {
            if (terminal != SignalType.CANCEL) {
                if (error == null)
                    downstream.onComplete();
                else
                    downstream.onError(error);
            }
        } catch (Throwable callbackError) {
            error = merge(error, callbackError);
        }
        if (error == null)
            closed.complete(null);
        else
            closed.completeExceptionally(error);
    }

    private static @Nullable Throwable merge(@Nullable Throwable primary, @Nullable Throwable secondary) {
        if (primary == null)
            return secondary;
        if (secondary != null && secondary != primary)
            primary.addSuppressed(secondary);
        return primary;
    }
}
