package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.query.QueryRenderMode;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherUtil;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

record QueryExecution(
        JSqlClientImplementor client,
        ReactiveConnectionManager manager,
        ReactiveExecutor executor,
        @Nullable Binding binding
) {
    static final class Binding {
        private volatile @Nullable ReactiveConnection connection;

        Binding(ReactiveConnection connection) {
            this.connection = connection;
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
            if (FetcherUtil.hasPostFetchColumns(client, plan.selections())) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException(
                        "Reactive queries do not yet support fetchers requiring additional SQL"
                ));
            }
            return manager.execute(existing, connection -> {
                String sql = connection.renderSql(plan.sql(), plan.variablePositions(), plan.variables().size());
                return executor.select(connection, sql, plan.variables())
                        .thenApply(rows -> QueryRows.read(client, plan, rows));
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }
}
