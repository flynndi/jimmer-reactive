package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.fetcher.impl.ColumnAccessors;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherSelection;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherUtil;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.Readers;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletionStage;

final class QueryRows {

    private QueryRows() {}

    static <R> List<R> read(ReactiveJSqlClientImplementor client, QueryPlan<R> plan, ReactiveResultSet result) {
        return finish(plan, raw(client, plan, result));
    }

    static CompletionStage<List<?>> load(QueryPlan<?> plan, List<?> rows, AssociationLoader loader) {
        if (plan.tupleCreator() == null && plan.selections().size() == 1) {
            return loader.load(rows);
        }
        int column = loader.fetch().selectionIndex();
        var creator = plan.tupleCreator();
        var entities = rows.stream().map(row -> ColumnAccessors.get(row, column, creator)).toList();
        return loader.load(entities).thenApply(loaded -> {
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
            return Readers.readRows(client, plan, MemoryResultSet.open(result));
        } catch (SQLException ex) {
            throw new ExecutionException("Could not read reactive query results", ex);
        }
    }
}
