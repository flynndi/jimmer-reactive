package io.github.flynndi.jimmer.reactive.impl;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.query.TypedQueryImplementor;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.babyfish.jimmer.sql.runtime.ExecutorContext;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

record QueryExecution(
        ReactiveJSqlClientImplementor client,
        ReactiveConnectionManager manager,
        ReactiveExecutor executor,
        @Nullable Binding binding) {
    static final class Binding {
        private volatile @Nullable ReactiveConnection connection;

        private volatile BooleanSupplier cancelled;
        private Set<QuerySubscription<?>> streams;
        private CompletableFuture<Void> idle;

        Binding(ReactiveConnection connection, BooleanSupplier cancelled) {
            this.connection = connection;
            this.cancelled = cancelled;
        }

        ReactiveConnection get() {
            var current = connection;
            if (current == null) {
                throw new IllegalStateException("The connection callback has completed");
            }
            return current;
        }

        synchronized void register(QuerySubscription<?> subscription) {
            get();
            if (cancelled.getAsBoolean())
                throw new CancellationException();
            if (streams == null)
                streams = new HashSet<>();
            streams.add(subscription);
        }

        void unregister(QuerySubscription<?> subscription) {
            CompletableFuture<Void> waiting;
            synchronized (this) {
                streams.remove(subscription);
                waiting = streams.isEmpty() ? idle : null;
            }
            if (waiting != null)
                waiting.complete(null);
        }

        void cancelStreams() {
            List<QuerySubscription<?>> active;
            synchronized (this) {
                active = streams == null ? List.of() : List.copyOf(streams);
            }
            for (var stream : active)
                stream.abort(new CancellationException("The connection callback has ended"));
        }

        // A consumer can finish its stage immediately after cancelling the stream.
        // Keep the connection until the driver has actually closed.
        <T> CompletionStage<T> close(CompletionStage<T> result) {
            synchronized (this) {
                connection = null;
                cancelled = () -> true;
                if (streams == null || streams.isEmpty())
                    return result;
                idle = new CompletableFuture<>();
            }
            cancelStreams();
            return idle.thenCompose(ignored -> result);
        }
    }

    <R> CompletionStage<List<R>> execute(TypedRootQuery<R> query) {
        return execute(query, Function.identity());
    }

    <R, X> CompletionStage<X> execute(TypedRootQuery<R> query, Function<List<R>, X> finish) {
        try {
            var existing = binding != null ? binding.get() : null;
            if (QueryPlan.isLimitZero(query)) {
                return CompletableFuture.completedFuture(finish.apply(List.of()));
            }
            var plan = QueryPlan.prepare(query);
            var rows = rowsFor(query);
            return onQueryConnection(existing, query,
                    statements -> rows.forRead(canCache(query, statements)).select(statements, plan).thenApply(finish));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    <R> Flow.Publisher<R> stream(TypedRootQuery<R> query, int batchSize) {
        if (batchSize <= 0)
            throw new IllegalArgumentException("Stream batch size must be positive");
        return subscriber -> Objects.requireNonNull(subscriber, "subscriber").onSubscribe(
                new QuerySubscription<R>(subscriber, batchSize, subscription -> stream(query, subscription)));
    }

    private <R> CompletionStage<Void> stream(TypedRootQuery<R> query, QuerySubscription<R> subscription) {
        var existing = binding != null ? binding.get() : null;
        if (QueryPlan.isLimitZero(query))
            return CompletableFuture.completedFuture(null);
        if (!QueryPlan.isReadOnly(query))
            throw new UnsupportedOperationException("Streaming requires a read-only query without a row lock");
        var plan = QueryPlan.prepare(query);
        var mapper = QueryRows.streamMapper(client, plan);
        if (binding != null)
            binding.register(subscription);
        try {
            var work = onQueryConnection(existing, query, subscription::isCancelled,
                    statements -> subscription.read(statements, plan, mapper));
            return binding == null ? work : work.whenComplete((value, error) -> binding.unregister(subscription));
        } catch (Throwable failure) {
            if (binding != null)
                binding.unregister(subscription);
            throw failure;
        }
    }

    boolean canCache(TypedRootQuery<?> query, StatementExecution statements) {
        if (binding != null || client.getCaches().isEmpty() || client.getSlaveConnectionManager() != null ||
                !QueryPlan.isReadOnly(query)) {
            return false;
        }
        // The framework can enlist this connection lazily on the very first read.
        try {
            return !statements.connection().isTransactionActive();
        } catch (RuntimeException unknown) {
            return false;
        }
    }

    QueryRows rowsFor(TypedRootQuery<?> query) {
        return new QueryRows(client, ((TypedQueryImplementor) query).getSelections());
    }

    CompletionStage<Boolean> exists(ConfigurableRootQuery<?, ?> query) {
        try {
            var existing = binding != null ? binding.get() : null;
            var plan = QueryPlan.exists(query);
            return onQueryConnection(existing, query,
                    statements -> statements.select(plan).thenApply(result -> !result.rows().isEmpty()));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    CompletionStage<Long> unlimitedCount(ConfigurableRootQuery<?, ?> query) {
        try {
            var existing = binding != null ? binding.get() : null;
            return onQueryConnection(existing, query, statements -> unlimitedCount(statements, query));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    CompletionStage<Long> unlimitedCount(StatementExecution statements, ConfigurableRootQuery<?, ?> query) {
        var plan = QueryPlan.unlimitedCount(query);
        return statements.select(plan).thenApply(rows -> QueryRows.read(client, plan, rows).getFirst());
    }

    <R> CompletionStage<R> onMutationConnection(
            @Nullable ReactiveConnection existing, Function<StatementExecution, CompletionStage<R>> work) {
        return onMutationConnection(existing, client.getExceptionTranslator(), work);
    }

    <R> CompletionStage<R> onMutationConnection(
            @Nullable ReactiveConnection existing, @Nullable ReactiveExceptionTranslator<Exception> translator,
            Function<StatementExecution, CompletionStage<R>> work) {
        return onConnection(manager, existing, translator, null,
                statements -> statements.mutate(client, () -> work.apply(statements)));
    }

    <R> CompletionStage<R> onConnection(
            @Nullable ReactiveConnection existing, Function<StatementExecution, CompletionStage<R>> work) {
        return onConnection(manager, existing, client.getExceptionTranslator(), null, work);
    }

    <R> CompletionStage<R> onQueryConnection(
            @Nullable ReactiveConnection existing, TypedRootQuery<?> query,
            Function<StatementExecution, CompletionStage<R>> work) {
        return onQueryConnection(existing, query, null, work);
    }

    private <R> CompletionStage<R> onQueryConnection(
            @Nullable ReactiveConnection existing, TypedRootQuery<?> query, @Nullable BooleanSupplier cancelled,
            Function<StatementExecution, CompletionStage<R>> work) {
        var slave = existing == null ? client.getSlaveConnectionManager() : null;
        var selected = slave != null && QueryPlan.isReadOnly(query) ? slave : manager;
        return onConnection(selected, existing, client.getExceptionTranslator(), cancelled, work);
    }

    private <R> CompletionStage<R> onConnection(
            ReactiveConnectionManager selected,
            @Nullable ReactiveConnection existing, @Nullable ReactiveExceptionTranslator<Exception> translator,
            @Nullable BooleanSupplier streamCancelled, Function<StatementExecution, CompletionStage<R>> work) {
        var context = client.isSqlLoggingEnabled() || translator != null ? ExecutorContext.create(client) : null;
        var log = ReactiveSqlLog.capture(client, context);
        return selected.executeCancellable(existing, (connection, cancelled) -> {
            BooleanSupplier signal = binding == null && streamCancelled == null ? cancelled
                    : () -> cancelled.getAsBoolean() || binding != null && binding.cancelled.getAsBoolean()
                            || streamCancelled != null && streamCancelled.getAsBoolean();
            connection.validateDialect(client.getDialect());
            var translation = translator != null ? new FailureTranslation(client, translator, context) : null;
            var statements = new StatementExecution(connection, executor, signal, log, translation);
            return translation == null ? work.apply(statements) : translation.execute(statements, () -> work.apply(statements));
        });
    }
}
