// Jimmer Reactive: Share SQL preparation between JDBC execution and connection-free query plans.
package org.babyfish.jimmer.sql.ast.impl.query;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.Ast;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.impl.AstVisitor;
import org.babyfish.jimmer.sql.ast.query.*;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.ast.tuple.Tuple3;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;
import org.jetbrains.annotations.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;

public class ConfigurableRootQueryImpl<T extends TableLike<?>, R>
        extends AbstractConfigurableTypedQueryImpl
        implements ConfigurableRootQuery<T, R>, TypedRootQueryImplementor<R> {

    ConfigurableRootQueryImpl(
            TypedQueryData data,
            MutableRootQueryImpl<T> baseQuery
    ) {
        super(data, baseQuery);
    }

    @SuppressWarnings("unchecked")
    @Override
    public MutableRootQueryImpl<T> getMutableQuery() {
        return (MutableRootQueryImpl<T>) super.getMutableQuery();
    }

    @Override
    public <X> ConfigurableRootQuery<T, X> reselect(
            BiFunction<MutableRootQuery<T>, T, ConfigurableRootQuery<T, X>> block
    ) {
        if (getData().oldSelections != null) {
            throw new IllegalStateException("The current query has been reselected, it cannot be reselect again");
        }
        MutableRootQueryImpl<T> baseQuery = getMutableQuery();
        if (baseQuery.isGroupByClauseUsed()) {
            throw new IllegalStateException("The current query uses group by clause, it cannot be reselected");
        }

        AstContext astContext = new AstContext(baseQuery.getSqlClient());
        AstVisitor visitor = new ReselectValidator(astContext);
        astContext.pushStatement(baseQuery);
        try {
            for (Selection<?> selection : getData().selections) {
                Ast.from(selection, visitor.getAstContext()).accept(visitor);
            }
        } finally {
            astContext.popStatement();
        }
        ConfigurableRootQuery<T, X> reselected = block.apply(
                baseQuery,
                baseQuery.getTable()
        );
        List<Selection<?>> selections = ((ConfigurableRootQueryImpl<T, X>) reselected).getData().selections;
        return new ConfigurableRootQueryImpl<>(
                getData().reselect(selections, null),
                baseQuery
        );
    }

    @Override
    public ConfigurableRootQuery<T, R> distinct() {
        TypedQueryData data = getData();
        if (data.distinct) {
            return this;
        }
        return new ConfigurableRootQueryImpl<>(
                data.distinct(),
                getMutableQuery()
        );
    }

    @Override
    public ConfigurableRootQuery<T, R> limit(int limit) {
        return limitImpl(limit, null);
    }

    @Override
    public ConfigurableRootQuery<T, R> offset(long offset) {
        return limitImpl(null, offset);
    }

    @Override
    public ConfigurableRootQuery<T, R> limit(int limit, long offset) {
        return limitImpl(limit, offset);
    }

    private ConfigurableRootQuery<T, R> limitImpl(@Nullable Integer limit, @Nullable Long offset) {
        TypedQueryData data = getData();
        if (limit == null) {
            limit = data.limit;
        }
        if (offset == null) {
            offset = data.offset;
        }
        if (data.limit == limit && data.offset == offset) {
            return this;
        }
        if (limit < 0) {
            throw new IllegalArgumentException("'limit' can not be less than 0");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("'offsetValue' can not be less than 0");
        }
        return new ConfigurableRootQueryImpl<>(
                data.limit(limit, offset),
                getMutableQuery()
        );
    }

    @Override
    public ConfigurableRootQuery<T, R> withoutSortingAndPaging() {
        TypedQueryData data = getData();
        if (data.withoutSortingAndPaging) {
            return this;
        }
        return new ConfigurableRootQueryImpl<>(
                data.withoutSortingAndPaging(),
                getMutableQuery()
        );
    }

    @Override
    @Nullable
    public ConfigurableRootQuery<T, R> reverseSorting() {
        TypedQueryData data = getData();
        if (data.reverseSorting) {
            return this;
        }
        boolean reversereverseSortOptimizationEnabled =
                data.reverseSortOptimizationEnabled != null ?
                        data.reverseSortOptimizationEnabled :
                        getSqlClient().isReverseSortOptimizationEnabled();
        if (!reversereverseSortOptimizationEnabled) {
            return this;
        }
        if (getMutableQuery().getOrders().isEmpty()) {
            return null;
        }
        return new ConfigurableRootQueryImpl<>(
                data.reverseSorting(),
                getMutableQuery()
        );
    }

    @Override
    public ConfigurableRootQuery<T, R> setReverseSortOptimizationEnabled(boolean enabled) {
        TypedQueryData data = this.getData();
        if (Objects.equals(data.reverseSortOptimizationEnabled, enabled)) {
            return this;
        }
        return new ConfigurableRootQueryImpl<>(
                data.reverseSortOptimizationEnabled(enabled),
                getMutableQuery()
        );
    }

    @Override
    public ConfigurableRootQuery<T, R> forUpdate(boolean forUpdate) {
        if (forUpdate) {
            return forUpdate(LockMode.UPDATE, LockWait.DEFAULT);
        }
        TypedQueryData data = getData();
        if (data.forUpdate == null) {
            return this;
        }
        return new ConfigurableRootQueryImpl<>(
                data.forUpdate(null),
                getMutableQuery()
        );
    }

    @Override
    public ConfigurableRootQuery<T, R> forUpdate(LockMode lockMode, LockWait lockWait) {
        TypedQueryData data = getData();
        ForUpdate forUpdate = new ForUpdate(lockMode, lockWait);
        if (Objects.equals(data.forUpdate, forUpdate)) {
            return this;
        }
        return new ConfigurableRootQueryImpl<>(
                data.forUpdate(forUpdate),
                getMutableQuery()
        );
    }

    @Override
    public ConfigurableRootQuery<T, R> hint(String hint) {
        TypedQueryData data = getData();
        return new ConfigurableRootQueryImpl<>(
                data.hint(hint),
                getMutableQuery()
        );
    }

    Tuple3<String, List<Object>, List<Integer>> prepareSql(SqlBuilder builder) {
        QueryAnalyzer analyzer = prepareAnalyzer(builder.getAstContext());
        builder.setQueryAnalysis(analyzer.analyze());
        renderTo(builder);
        return builder.build();
    }

    QueryAnalyzer prepareAnalyzer(AstContext astContext) {
        QueryAnalyzer analyzer = new QueryAnalyzer(astContext, this);
        if (!getMutableQuery().isFrozen()) {
            applyVirtualPredicates(astContext);
            getMutableQuery().applyGlobalFilters(
                    astContext,
                    getMutableQuery().getContext().getFilterLevel(),
                    getData().selections,
                    analyzer.analyzeJoinRequirements()
            );
        }
        return analyzer;
    }

    @Override
    public ForUpdate getForUpdate() {
        return getData().forUpdate;
    }

    @Override
    public TypedRootQuery<R> withLimit(int limit) {
        if (getData().limit == Integer.MAX_VALUE) {
            return limit(limit);
        }
        return this;
    }

    private static class ReselectValidator extends AstVisitor {

        ReselectValidator(AstContext astContext) {
            super(astContext);
        }

        @Override
        public boolean visitSubQuery(TypedSubQuery<?> subQuery) {
            return false;
        }

        @Override
        public void visitAggregation(String functionName, Expression<?> expression, String prefix) {
            throw new IllegalStateException(
                    "The current query uses aggregation function in select clause, it cannot be reselected"
            );
        }
    }
}
