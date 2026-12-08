package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherSelection;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherUtil;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.Selectors;

import java.sql.SQLException;
import java.util.List;

final class QueryRows {

    private QueryRows() {}

    static <R> List<R> read(JSqlClientImplementor client, QueryPlan<R> plan, ReactiveResultSet result) {
        return finish(plan, raw(client, plan, result));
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
        return (List<R>) rows;
    }

    static List<?> raw(JSqlClientImplementor client, QueryPlan<?> plan, ReactiveResultSet result) {
        try {
            return Selectors.readRawRows(client, plan, MemoryResultSet.open(result));
        } catch (SQLException ex) {
            throw new ExecutionException("Could not read reactive query results", ex);
        }
    }
}
