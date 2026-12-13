package org.babyfish.jimmer.sql.ast.impl.query;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherSelection;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;
import org.babyfish.jimmer.sql.runtime.TupleCreator;
import org.jspecify.annotations.Nullable;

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
        @Nullable ForUpdate forUpdate) {
    public QueryPlan {
        // Unlike List.copyOf, this also preserves SQL nulls represented by Java null.
        variables = Collections.unmodifiableList(new ArrayList<>(variables));
        variablePositions = List.copyOf(variablePositions);
        selections = List.copyOf(selections);
    }

    // Inspect the original root before count and pagination rewrite it or remove a lock.
    public static boolean isReadOnly(TypedRootQuery<?> query) {
        if (query instanceof MergedTypedRootQueryImpl<?> merged) {
            for (var branch : merged.queries) {
                if (!isReadOnly(branch))
                    return false;
            }
            return true;
        }
        if (!(query instanceof ConfigurableRootQueryImpl<?, ?> root) || root.getForUpdate() != null) {
            return false;
        }
        var purpose = root.getMutableQuery().getPurpose();
        return purpose == ExecutionPurpose.QUERY || purpose == ExecutionPurpose.LOAD;
    }

    public static boolean isLimitZero(TypedRootQuery<?> query) {
        return query instanceof ConfigurableRootQuery<?, ?> root && isLimitZero(root);
    }

    public static boolean isLimitZero(ConfigurableRootQuery<?, ?> query) {
        return implementation(query).getData().limit == 0;
    }

    private static ConfigurableRootQueryImpl<?, ?> implementation(ConfigurableRootQuery<?, ?> query) {
        if (query instanceof ConfigurableRootQueryImpl<?, ?> impl) {
            return impl;
        }
        throw new IllegalArgumentException("Expected a Jimmer configurable root query");
    }

    public static <R> QueryPlan<R> prepare(TypedRootQuery<R> query) {
        return prepare(query, QueryRenderMode.NORMAL);
    }

    public static <R> QueryPlan<R> prepare(TypedRootQuery<R> query, QueryRenderMode mode) {
        if (query instanceof ConfigurableRootQuery<?, R> root) {
            return prepare(root, mode);
        }
        if (query instanceof MergedTypedRootQueryImpl<R> merged) {
            return merged.preparePlan(mode);
        }
        throw new IllegalArgumentException("Expected a Jimmer typed root query");
    }

    public static <R> QueryPlan<R> prepare(ConfigurableRootQuery<?, R> query) {
        return prepare(query, QueryRenderMode.NORMAL);
    }

    public static <R> QueryPlan<R> prepare(ConfigurableRootQuery<?, R> query, QueryRenderMode mode) {
        var impl = implementation(query);
        // Rendering applies filters and freezes the shared AST, including its joined tables.
        synchronized (impl.getMutableQuery()) {
            var builder = builder(impl, mode);
            impl.renderPreparedSql(builder);
            var result = builder.build();
            return new QueryPlan<>(
                    result.get_1(), result.get_2(), result.get_3(),
                    impl.getSelections(), impl.getTupleCreator(), impl.getMutableQuery().getPurpose(), impl.getForUpdate());
        }
    }

    public static QueryPlan<?> exists(ConfigurableRootQuery<?, ?> query) {
        var limited = query.limit(1, 0L);
        var impl = implementation(limited);
        synchronized (impl.getMutableQuery()) {
            // Preserve grouping and computed projections (e.g. count(*) returns a row even on empty input).
            if (!canReselect(impl)) {
                return prepare(limited, QueryRenderMode.WITHOUT_ROOT_SORTING);
            }
            impl.prepareAnalyzer(new AstContext(impl.getSqlClient()));
            var probe = limited.reselect((root, table) -> root.select(Expression.constant(1)));
            return prepare(probe, QueryRenderMode.WITHOUT_ROOT_SORTING);
        }
    }

    private static boolean canReselect(ConfigurableRootQueryImpl<?, ?> impl) {
        var data = impl.getData();
        return data.oldSelections == null && !impl.getMutableQuery().isGroupByClauseUsed() &&
                data.selections.stream().allMatch(s -> s instanceof PropExpression<?> ||
                        s instanceof Table<?> || s instanceof FetcherSelection<?>);
    }

    public static QueryPlan<Long> unlimitedCount(ConfigurableRootQuery<?, ?> query) {
        synchronized (implementation(query).getMutableQuery()) {
            return prepareUnlimitedCount(query);
        }
    }

    private static QueryPlan<Long> prepareUnlimitedCount(ConfigurableRootQuery<?, ?> query) {
        var unpaged = query.forUpdate(false).limit(Integer.MAX_VALUE, 0).withoutSortingAndPaging();
        var impl = implementation(unpaged);
        // Regular entity/column queries can use Jimmer's reselect and discard projection-only joins.
        if (!impl.getData().distinct && canReselect(impl)) {
            // Filters on joins referenced only by the data projection must be applied before reselect freezes the root.
            impl.prepareAnalyzer(new AstContext(impl.getSqlClient()));
            ConfigurableRootQuery<?, Long> count = unpaged.<Long> reselect((root, table) -> root.select(Expression.rowCount()));
            return prepare(count);
        }
        // DISTINCT, grouped and computed projections can change the number of result rows.
        // Render in the same builder so parameter offsets include the count prefix.
        var builder = builder(impl, QueryRenderMode.NORMAL);
        builder.sql("select count(1) from (");
        impl.renderPreparedSql(builder);
        var result = builder.sql(") tb_simple_count__").build();
        return new QueryPlan<>(result.get_1(), result.get_2(), result.get_3(),
                List.of(Expression.rowCount()), null, impl.getMutableQuery().getPurpose(), null);
    }

    private static SqlBuilder builder(ConfigurableRootQueryImpl<?, ?> impl, QueryRenderMode mode) {
        var root = impl.getMutableQuery();
        // Keep Jimmer's key conversion and tuple rendering without binding JDBC arrays for association loads.
        var context = new AstContext(root.getSqlClient(), mode, root.getPurpose() == ExecutionPurpose.LOAD);
        return SqlBuilder.withVariablePositions(context);
    }
}
