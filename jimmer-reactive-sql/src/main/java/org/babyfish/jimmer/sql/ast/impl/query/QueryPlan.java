package org.babyfish.jimmer.sql.ast.impl.query;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;
import org.babyfish.jimmer.sql.runtime.TupleCreator;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Internal bridge to non-JDBC execution. Copies the lists, retaining the original
 * selection metadata and bound values for result mapping and driver conversion.
 */
public record QueryPlan<R>(
        String sql,
        List<Object> variables,
        List<Integer> variablePositions,
        List<Selection<?>> selections,
        @Nullable TupleCreator<?> tupleCreator,
        ExecutionPurpose purpose,
        @Nullable ForUpdate forUpdate
) {
    public QueryPlan {
        // Unlike List.copyOf, this also preserves SQL nulls represented by Java null.
        variables = Collections.unmodifiableList(new ArrayList<>(variables));
        variablePositions = List.copyOf(variablePositions);
        selections = List.copyOf(selections);
    }

    public static <R> QueryPlan<R> prepare(ConfigurableRootQuery<?, R> query) {
        if (!(query instanceof ConfigurableRootQueryImpl<?, ?> impl)) {
            throw new IllegalArgumentException("Expected a Jimmer configurable root query");
        }
        var root = impl.getMutableQuery();
        var result = impl.prepareSql(SqlBuilder.withVariablePositions(new AstContext(root.getSqlClient())));
        return new QueryPlan<>(
                result.get_1(), result.get_2(), result.get_3(),
                impl.getSelections(), impl.getTupleCreator(), root.getPurpose(), impl.getForUpdate()
        );
    }
}
