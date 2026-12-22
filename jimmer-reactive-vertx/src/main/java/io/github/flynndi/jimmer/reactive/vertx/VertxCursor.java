package io.github.flynndi.jimmer.reactive.vertx;

import java.util.Iterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.function.Supplier;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.vertx.core.Completable;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.sqlclient.Cursor;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;

/** Only request and cancel cross threads. The transaction context owns all driver state. */
final class VertxCursor implements Flow.Subscription {

    private final VertxReactiveConnection connection;
    private final Context owner;
    private final Supplier<Future<PreparedStatement>> prepare;
    private final Tuple parameters;
    private final int batchSize;
    private final Flow.Subscriber<? super ReactiveResultSet.Row> subscriber;
    private final CompletableFuture<Void> closed = new CompletableFuture<>();

    private long demand;
    private boolean active = true;
    private volatile boolean stopped;
    private volatile IllegalArgumentException invalid;
    private PreparedStatement statement;
    private Cursor cursor;
    private Iterator<Row> pending;

    VertxCursor(VertxReactiveConnection connection, Context owner, Supplier<Future<PreparedStatement>> prepare,
            Tuple parameters, int batchSize, Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
        this.connection = connection;
        this.owner = owner;
        this.prepare = prepare;
        this.parameters = parameters;
        this.batchSize = batchSize;
        this.subscriber = subscriber;
    }

    CompletionStage<Void> subscribe(Transaction transaction) {
        // A synchronous request must not prepare anything until onSubscribe returns normally.
        subscriber.onSubscribe(this);
        var completion = closed.minimalCompletionStage();
        if (transaction instanceof VertxReactiveConnection.CursorTransaction managed)
            managed.register(this, completion);
        advance();
        return completion;
    }

    @Override
    public synchronized void request(long n) {
        if (stopped || invalid != null)
            return;
        if (n <= 0)
            invalid = new IllegalArgumentException("Demand must be positive");
        else
            demand = n > Long.MAX_VALUE - demand ? Long.MAX_VALUE : demand + n;
        wake();
    }

    @Override
    public synchronized void cancel() {
        if (!stopped) {
            stopped = true;
            wake();
        }
    }

    // Coalesce requests while preparing, reading or delivering a batch, including reentrant demand.
    private void wake() {
        if (!active) {
            active = true;
            owner.runOnContext(ignored -> advance());
        }
    }

    private void advance() {
        int count;
        synchronized (this) {
            count = (int) Math.min(demand, batchSize);
            if (count == 0 && !stopped && invalid == null) {
                active = false;
                return;
            }
        }
        if (stopped || invalid != null) {
            close(invalid);
        } else if (pending != null) {
            deliver(count);
        } else if (statement == null) {
            command(prepare, (prepared, error) -> {
                statement = prepared;
                if (error != null)
                    close(error);
                else
                    advance();
            });
        } else {
            command(() -> {
                if (cursor == null)
                    cursor = statement.cursor(parameters);
                return cursor.read(count);
            }, (rows, error) -> received(rows, error, count));
        }
    }

    private void received(RowSet<Row> rows, Throwable error, int count) {
        if (error != null) {
            close(error);
            return;
        }
        try {
            pending = rows.iterator();
        } catch (Throwable failure) {
            close(failure);
            return;
        }
        deliver(count);
    }

    // A driver may return the entire result for read(n). Keep its iterator until demand catches up.
    private void deliver(int count) {
        try {
            var failure = connection.rejection(false);
            if (failure != null) {
                close(failure);
                return;
            }
            int delivered = 0;
            while (!stopped && invalid == null && delivered < count && pending.hasNext()) {
                subscriber.onNext(VertxReactiveConnection.adaptRow(pending.next()));
                delivered++;
            }
            if (stopped || invalid != null) {
                close(invalid);
                return;
            }
            if (!pending.hasNext()) {
                pending = null;
                if (!cursor.hasMore()) {
                    close(null);
                    return;
                }
            }
            synchronized (this) {
                if (demand != Long.MAX_VALUE)
                    demand -= delivered;
            }
        } catch (Throwable failure) {
            close(failure);
            return;
        }
        if (pending != null)
            owner.runOnContext(ignored -> advance());
        else
            advance();
    }

    private <T> void command(Supplier<Future<T>> action, Completable<T> callback) {
        try {
            var failure = connection.rejection(false);
            if (failure != null)
                throw failure;
            resume(action.get(), callback);
        } catch (Throwable failure) {
            callback.complete(null, failure);
        }
    }

    // Completed futures must not recurse across batches. A wrapper may also complete off-context.
    private <T> void resume(Future<T> future, Completable<T> callback) {
        future.onComplete((value, error) -> owner.runOnContext(v -> callback.complete(value, error)));
    }

    private void close(Throwable failure) {
        pending = null;
        if (statement == null) {
            finish(failure);
            return;
        }
        // Each close is a separate wire command. Recheck ownership between them.
        Supplier<Future<Void>> release;
        if (cursor != null) {
            release = cursor::close;
            cursor = null;
        } else {
            release = statement::close;
            statement = null;
        }
        try {
            var stale = connection.rejection(true);
            if (stale != null)
                finish(failure != null ? failure : stale);
            else
                resume(release.get(), (v, error) -> close(merge(failure, error)));
        } catch (Throwable error) {
            close(merge(failure, error));
        }
    }

    private void finish(Throwable failure) {
        boolean signal;
        synchronized (this) {
            if (failure == null)
                failure = invalid;
            signal = !stopped;
            stopped = true;
        }
        try {
            if (signal) {
                if (failure == null)
                    subscriber.onComplete();
                else
                    subscriber.onError(failure);
            }
        } catch (Throwable error) {
            failure = merge(failure, error);
        }
        if (failure == null)
            closed.complete(null);
        else
            closed.completeExceptionally(failure);
    }

    private static Throwable merge(Throwable primary, Throwable secondary) {
        if (primary == null)
            return secondary;
        if (secondary != null && secondary != primary)
            primary.addSuppressed(secondary);
        return primary;
    }
}
