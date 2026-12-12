package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationQueries;
import org.babyfish.jimmer.sql.fetcher.impl.ColumnAccessors;
import org.babyfish.jimmer.sql.fetcher.impl.FetchTarget;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherSelection;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherUtil;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.Readers;
import org.jspecify.annotations.Nullable;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class QueryRows {

    private final ReactiveJSqlClientImplementor client;
    private final @Nullable AssociationFetch fetch;
    private final @Nullable AssociationQueries queries;
    private final @Nullable QueryRows continuation;

    QueryRows(ReactiveJSqlClientImplementor client, List<Selection<?>> selections) {
        this(client, AssociationFetch.describe(client, selections));
    }

    private QueryRows(ReactiveJSqlClientImplementor client, @Nullable AssociationFetch fetch) {
        this.client = client;
        this.fetch = fetch;
        queries = fetch != null ? AssociationQueries.forField(client, fetch.field()) : null;
        continuation = fetch != null && fetch.continuation() != null ? new QueryRows(client, fetch.continuation()) : null;
    }

    <R> CompletionStage<List<R>> select(StatementExecution statements, QueryPlan<R> plan) {
        return selectLoaded(statements, plan).thenApply(rows -> finish(plan, rows));
    }

    private CompletionStage<List<?>> selectLoaded(StatementExecution statements, QueryPlan<?> plan) {
        var rows = selectResolved(statements, plan);
        if (fetch == null) return rows;
        var loader = new AssociationLoader(fetch, queries, batch -> continuation != null ?
                continuation.selectLoaded(statements, batch) : selectResolved(statements, batch));
        return rows.thenCompose(values -> load(plan, values, fetch.selectionIndex(), loader::load));
    }

    private CompletionStage<List<?>> selectResolved(StatementExecution statements, QueryPlan<?> plan) {
        var targets = FetchTarget.transientFields(client, plan.selections());
        CompletionStage<List<?>> rows = statements.select(plan).thenApply(result -> raw(client, plan, result));
        for (var target : targets) {
            rows = rows.thenCompose(values -> load(plan, values, target.selectionIndex(),
                    entities -> resolve(statements, target, entities)));
        }
        return rows;
    }

    private CompletionStage<List<?>> resolve(StatementExecution statements, FetchTarget target, List<?> entities) {
        var index = new AssociationIndex(target, entities);
        var keys = index.keys();
        if (keys.isEmpty()) return CompletableFuture.completedFuture(entities);
        var values = new HashMap<Object, Object>();
        CompletionStage<Void> done = CompletableFuture.completedFuture(null);
        for (int start = 0; start < keys.size(); ) {
            int end = start + Math.min(target.batchSize(), keys.size() - start);
            var batch = keys.subList(start, end);
            done = done.thenCompose(ignored -> {
                statements.checkCancelled();
                return client.resolveTransient(target.field(), batch, statements.connection(), statements.cancelled())
                        .thenAccept(values::putAll);
            });
            start = end;
        }
        return done.thenApply(ignored -> {
            statements.checkCancelled();
            return index.attach(values::get);
        });
    }

    static <R> List<R> read(ReactiveJSqlClientImplementor client, QueryPlan<R> plan, ReactiveResultSet result) {
        return finish(plan, raw(client, plan, result));
    }

    private static CompletionStage<List<?>> load(QueryPlan<?> plan, List<?> rows, int column,
                                                  Function<List<?>, CompletionStage<List<?>>> loader) {
        if (plan.tupleCreator() == null && plan.selections().size() == 1) {
            return loader.apply(rows);
        }
        var creator = plan.tupleCreator();
        var entities = rows.stream().map(row -> ColumnAccessors.get(row, column, creator)).toList();
        return loader.apply(entities).thenApply(loaded -> {
            var result = new ArrayList<>(rows.size());
            var replacement = new HashMap<Integer, Object>(1);
            for (int i = 0; i < rows.size(); i++) {
                replacement.put(column, loaded.get(i));
                result.add(ColumnAccessors.setRaw(rows.get(i), replacement, creator));
            }
            return result;
        });
    }

    @SuppressWarnings("unchecked")
    static <R> List<R> finish(QueryPlan<R> plan, List<?> rows) {
        for (var selection : plan.selections()) {
            if (selection instanceof FetcherSelection<?> fetch && fetch.getConverter() != null) {
                return rows.stream().map(row -> (R) FetcherUtil.convert(
                        plan.selections(), plan.tupleCreator(), row
                )).toList();
            }
        }
        // FetcherUtil.convert above invokes the tuple creator when it replaces a DTO column.
        if (plan.tupleCreator() != null) {
            return rows.stream().map(row -> (R) plan.tupleCreator().createTuple((Object[]) row)).toList();
        }
        return (List<R>) rows;
    }

    static List<?> raw(ReactiveJSqlClientImplementor client, QueryPlan<?> plan, ReactiveResultSet result) {
        try {
            return Readers.readRows(client, plan, MemoryResultSet.open(result, client.getZoneId()));
        } catch (SQLException ex) {
            throw new ExecutionException("Could not read reactive query results", ex);
        }
    }
}
