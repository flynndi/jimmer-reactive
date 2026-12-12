package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.query.QueryRenderMode;
import org.babyfish.jimmer.sql.ast.impl.query.TypedQueryImplementor;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

record QueryExecution(
        ReactiveJSqlClientImplementor client,
        ReactiveConnectionManager manager,
        ReactiveExecutor executor,
        @Nullable Binding binding
) {
    static final class Binding {
        private volatile @Nullable ReactiveConnection connection;

        private volatile BooleanSupplier cancelled;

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

        void close() {
            connection = null;
            cancelled = () -> true;
        }
    }

    <R> CompletionStage<List<R>> execute(TypedRootQuery<R> query) {
        return execute(query, Function.identity());
    }

    <R, X> CompletionStage<X> execute(TypedRootQuery<R> query, Function<List<R>, X> finish) {
        return execute(query, QueryRenderMode.NORMAL, finish);
    }

    <R, X> CompletionStage<X> execute(
            TypedRootQuery<R> query, QueryRenderMode mode, Function<List<R>, X> finish
    ) {
        try {
            var existing = binding != null ? binding.get() : null;
            if (QueryPlan.isLimitZero(query)) {
                return CompletableFuture.completedFuture(finish.apply(List.of()));
            }
            var plan = QueryPlan.prepare(query, mode);
            var rows = rowsFor(query);
            return onConnection(existing, statements -> rows.select(statements, plan).thenApply(finish));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    QueryRows rowsFor(TypedRootQuery<?> query) {
        return new QueryRows(client, ((TypedQueryImplementor) query).getSelections());
    }

    CompletionStage<Long> unlimitedCount(ConfigurableRootQuery<?, ?> query) {
        try {
            var existing = binding != null ? binding.get() : null;
            return onConnection(existing, statements -> unlimitedCount(statements, query));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    CompletionStage<Long> unlimitedCount(StatementExecution statements, ConfigurableRootQuery<?, ?> query) {
        var plan = QueryPlan.unlimitedCount(query);
        return statements.select(plan).thenApply(rows -> QueryRows.read(client, plan, rows).getFirst());
    }

    <R> CompletionStage<R> onMutationConnection(
            @Nullable ReactiveConnection existing, Function<StatementExecution, CompletionStage<R>> work
    ) {
        var operator = client.getTransactionCacheOperator();
        if (operator == null) return onConnection(existing, work);
        return onConnection(existing, statements -> {
            statements.checkCancelled();
            // Record first: cancellation or a listener failure can occur after the driver has changed a row.
            return operator.recordAll(statements.connection()).thenCompose(ignored -> {
                statements.checkCancelled();
                return work.apply(statements);
            });
        });
    }

    <R> CompletionStage<R> onConnection(
            @Nullable ReactiveConnection existing, Function<StatementExecution, CompletionStage<R>> work
    ) {
        var log = ReactiveSqlLog.capture(client);
        return manager.executeCancellable(existing, (connection, cancelled) -> {
            BooleanSupplier signal = binding == null ? cancelled :
                    () -> cancelled.getAsBoolean() || binding.cancelled.getAsBoolean();
            return work.apply(new StatementExecution(connection, executor, signal, log));
        });
    }
}
