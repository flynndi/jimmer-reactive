package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactivePageFactory;
import io.github.flynndi.jimmer.reactive.ReactivePageSource;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ReactivePages {

    private ReactivePages() {}

    static <R, P> CompletionStage<P> fetch(
            QueryExecution execution, ConfigurableRootQuery<?, R> query, int pageIndex, int pageSize,
            ReactivePageFactory<R, P> factory
    ) {
        try {
            var connection = execution.binding() != null ? execution.binding().get() : null;
            Objects.requireNonNull(factory, "pageFactory");
            if (pageSize == 0 || pageSize == -1 || pageSize == Integer.MAX_VALUE) {
                var source = new ReactivePageSource(0, Integer.MAX_VALUE);
                return execution.execute(query, rows -> factory.create(rows, rows.size(), source));
            }
            if (pageSize < 0) {
                throw new IllegalArgumentException("pageSize cannot be less than -1");
            }
            if (pageIndex < 0) {
                var source = new ReactivePageSource(0, pageSize);
                return CompletableFuture.completedFuture(factory.create(List.of(), 0, source));
            }
            var selection = execution.rowsFor(query);
            var source = new ReactivePageSource(pageIndex, pageSize);
            long offset = (long) pageIndex * pageSize;
            return execution.onQueryConnection(connection, query, statements ->
                    execution.unlimitedCount(statements, query).thenCompose(total -> {
                        if (offset >= total) {
                            return CompletableFuture.completedFuture(factory.create(List.of(), total, source));
                        }
                        var window = window(query, offset, pageSize, total);
                        return selection.forRead(execution.canCache(query, statements))
                                .select(statements, QueryPlan.prepare(window.query())).thenApply(rows ->
                                factory.create(window.reversed() ? rows.reversed() : rows, total, source));
                    })
            );
        } catch (Throwable ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    private record Window<R>(ConfigurableRootQuery<?, R> query, boolean reversed) {}

    private static <R> Window<R> window(ConfigurableRootQuery<?, R> query, long offset, int pageSize, long total) {
        if (offset + pageSize / 2 > total / 2) {
            var reversed = query.reverseSorting();
            // The AST returns this query when disabled, and null when there is no ordering.
            if (reversed != null && reversed != query) {
                int limit = (int) Math.min(pageSize, total - offset);
                return new Window<>(reversed.limit(limit, total - offset - limit), true);
            }
        }
        return new Window<>(query.limit(pageSize, offset), false);
    }
}
