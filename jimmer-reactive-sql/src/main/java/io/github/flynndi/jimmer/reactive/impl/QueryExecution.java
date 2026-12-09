package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.query.QueryRenderMode;
import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationQueries;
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
            var fetch = AssociationFetch.describe(client, plan.selections());
            var queries = fetch != null ? AssociationQueries.forField(client, fetch.field()) : null;
            return onConnection(existing, statements -> {
                var root = statements.select(plan);
                if (fetch == null) {
                    return root.thenApply(rows -> finish.apply(QueryRows.read(client, plan, rows)));
                }
                var loader = new AssociationLoader(fetch, queries, batch ->
                        statements.select(batch).thenApply(rows -> QueryRows.raw(client, batch, rows)));
                return root.thenCompose(rows -> QueryRows.load(plan, QueryRows.raw(client, plan, rows), loader))
                        .thenApply(loaded -> finish.apply(QueryRows.finish(plan, loaded)));
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    <R> CompletionStage<R> onConnection(
            @Nullable ReactiveConnection existing, Function<StatementExecution, CompletionStage<R>> work
    ) {
        return manager.executeCancellable(existing, (connection, cancelled) -> {
            BooleanSupplier signal = binding == null ? cancelled :
                    () -> cancelled.getAsBoolean() || binding.cancelled.getAsBoolean();
            return work.apply(new StatementExecution(connection, executor, signal));
        });
    }
}
