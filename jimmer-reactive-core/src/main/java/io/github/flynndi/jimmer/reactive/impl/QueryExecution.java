package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.query.QueryRenderMode;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationQueries;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;

record QueryExecution(
        JSqlClientImplementor client,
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

    <R> CompletionStage<List<R>> execute(ConfigurableRootQuery<?, R> query) {
        return execute(query, QueryRenderMode.NORMAL);
    }

    <R> CompletionStage<List<R>> execute(ConfigurableRootQuery<?, R> query, QueryRenderMode mode) {
        try {
            var existing = binding != null ? binding.get() : null;
            if (QueryPlan.isLimitZero(query)) {
                return CompletableFuture.completedFuture(List.of());
            }
            var plan = QueryPlan.prepare(query, mode);
            var fetch = AssociationFetch.describe(client, plan.selections());
            var queries = fetch != null ? AssociationQueries.forField(client, fetch.field()) : null;
            return manager.executeCancellable(existing, (connection, queryCancelled) -> {
                BooleanSupplier cancelled = binding == null ? queryCancelled :
                        () -> queryCancelled.getAsBoolean() || binding.cancelled.getAsBoolean();
                var root = select(connection, plan, cancelled);
                if (fetch == null) {
                    return root.thenApply(rows -> QueryRows.read(client, plan, rows));
                }
                var loader = new AssociationLoader(fetch, queries, batch ->
                        select(connection, batch, cancelled).thenApply(rows -> QueryRows.raw(client, batch, rows)));
                return root.thenCompose(rows -> loader.load(QueryRows.raw(client, plan, rows)))
                        .thenApply(loaded -> QueryRows.finish(plan, loaded));
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private CompletionStage<ReactiveResultSet> select(
            ReactiveConnection connection, QueryPlan<?> plan, BooleanSupplier cancelled
    ) {
        if (cancelled.getAsBoolean()) {
            throw new CancellationException();
        }
        String sql = connection.renderSql(plan.sql(), plan.variablePositions(), plan.variables().size());
        // Drain the driver's stage before release, but do not read or attach cancelled rows.
        return executor.select(connection, sql, plan.variables()).thenApply(rows -> {
            if (cancelled.getAsBoolean()) {
                throw new CancellationException();
            }
            return rows;
        });
    }
}
