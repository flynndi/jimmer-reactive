package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.Selectors;

import java.sql.SQLException;
import java.util.List;

final class QueryRows {

    private QueryRows() {}

    static <R> List<R> read(JSqlClientImplementor client, QueryPlan<R> plan, ReactiveResultSet result) {
        try {
            return Selectors.readRows(client, plan, MemoryResultSet.open(result));
        } catch (SQLException ex) {
            throw new ExecutionException("Could not read reactive query results", ex);
        }
    }
}
