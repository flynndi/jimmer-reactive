package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.sql.ast.impl.EntityIdQuery;
import org.babyfish.jimmer.sql.ast.impl.query.SingleResultMode;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class IdQueries {

    private IdQueries() {}

    static <E> CompletionStage<@Nullable E> one(
            QueryExecution execution, Class<E> type, @Nullable Fetcher<E> fetcher, Object id
    ) {
        try {
            return load(execution, type, fetcher, EntityIdQuery.singleton(id), SingleResultMode.FIRST_OR_NULL::read);
        } catch (IllegalArgumentException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    static <E> CompletionStage<List<E>> many(
            QueryExecution execution, Class<E> type, @Nullable Fetcher<E> fetcher, Iterable<?> ids
    ) {
        return load(execution, type, fetcher, ids, Function.identity());
    }

    private static <E, R> CompletionStage<R> load(
            QueryExecution execution, Class<E> type, @Nullable Fetcher<E> fetcher,
            Iterable<?> ids, Function<List<E>, R> finish
    ) {
        try {
            if (execution.binding() != null) {
                execution.binding().get();
            }
            var lookup = EntityIdQuery.prepare(type, fetcher, ids);
            if (lookup == null) {
                return CompletableFuture.completedFuture(finish.apply(List.of()));
            }
            return execution.execute(lookup.query(execution.client(), ExecutionPurpose.LOAD, false), finish);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }
}
