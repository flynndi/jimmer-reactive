// Jimmer Reactive: Prepare merged branches and record bind positions without acquiring a connection.
package org.babyfish.jimmer.sql.ast.impl.query;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.Ast;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.impl.AstVisitor;
import org.babyfish.jimmer.sql.ast.impl.ExpressionImplementor;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.table.TableTypeProvider;
import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.babyfish.jimmer.sql.ast.tuple.Tuple3;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherSelection;
import org.babyfish.jimmer.sql.runtime.*;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeMap;

public class MergedTypedRootQueryImpl<R> implements TypedRootQueryImplementor<R>, TypedQueryImplementor {

    final ReactiveJSqlClientImplementor sqlClient;

    private final String operator;
    private final List<Selection<?>> selections;
    private final TupleCreator<?> tupleCreator;
    private final ForUpdate forUpdate;
    protected final TypedRootQueryImplementor<?>[] queries;

    @SafeVarargs
    public static <R> TypedRootQuery<R> of(String operator, TypedRootQuery<R>... queries) {
        switch (queries.length) {
            case 0:
                throw new IllegalArgumentException("No queries are specified");
            case 1:
                return queries[0];
            default:
                return new MergedTypedRootQueryImpl<>(
                        ((TypedQueryImplementor)queries[0]).getSqlClient(),
                        operator,
                        queries
                );
        }
    }

    private MergedTypedRootQueryImpl(
            ReactiveJSqlClientImplementor sqlClient,
            String operator,
            TypedRootQuery<R>[] queries
    ) {
        this.sqlClient = sqlClient;
        this.operator = operator;
        if (queries.length < 2) {
            throw new IllegalArgumentException("`queries.length` must not be less than 2");
        }
        TypedRootQueryImplementor<?>[] queryArr = new TypedRootQueryImplementor[queries.length];
        queryArr[0] = (TypedRootQueryImplementor<?>) queries[0];
        List<Selection<?>> selectionArr = null;
        ForUpdate forUpdate = queryArr[0].getForUpdate();
        for (int i = 1; i < queryArr.length; i++) {
            queryArr[i] = (TypedRootQueryImplementor<?>) queries[i];
            selectionArr = mergedSelections(
                    queryArr[0].getSelections(),
                    queryArr[i].getSelections()
            );
            forUpdate = ForUpdate.combine(forUpdate, queryArr[i].getForUpdate());
        }
        this.queries = queryArr;
        selections = selectionArr;
        tupleCreator = queryArr[0].getTupleCreator();
        this.forUpdate = forUpdate;
    }

    private MergedTypedRootQueryImpl(
            ReactiveJSqlClientImplementor sqlClient,
            String operator,
            List<Selection<?>> selections,
            TupleCreator<?> tupleCreator,
            ForUpdate forUpdate,
            TypedRootQueryImplementor<?>[] queries
    ) {
        this.sqlClient = sqlClient;
        this.operator = operator;
        this.selections = selections;
        this.tupleCreator = tupleCreator;
        this.forUpdate = forUpdate;
        this.queries = Arrays.copyOf(queries, queries.length);
    }

    private static List<Selection<?>> mergedSelections(
            List<Selection<?>> list1,
            List<Selection<?>> list2
    ) {
        if (list1.size() != list2.size()) {
            throw new IllegalArgumentException(
                    "Cannot merged sub queries with different selections"
            );
        }
        int size = list1.size();
        for (int index = 0; index < size; index++) {
            if (!isSameType(list1.get(index), list2.get(index))) {
                throw new IllegalArgumentException(
                        "Cannot merged sub queries with different selections"
                );
            }
        }
        return list1;
    }

    private static boolean isSameType(Selection<?> a, Selection<?> b) {
        if (a instanceof TableTypeProvider && b instanceof TableTypeProvider) {
            return ((TableTypeProvider) a).getImmutableType() == ((TableTypeProvider) b).getImmutableType();
        }
        if (a instanceof FetcherSelection<?> && b instanceof FetcherSelection<?>) {
            return ((FetcherSelection<?>) a).getFetcher().equals(((FetcherSelection<?>) b).getFetcher());
        }
        if (a instanceof Expression<?> && b instanceof Expression<?>) {
            return ((ExpressionImplementor<?>) a).getType() ==
                   ((ExpressionImplementor<?>) b).getType();
        }
        return false;
    }

    QueryPlan<R> preparePlan(QueryRenderMode mode) {
        var branches = new ArrayList<ConfigurableRootQueryImpl<?, ?>>();
        collectBranches(branches);
        var roots = new TreeMap<Long, MutableRootQueryImpl<?>>();
        for (var branch : branches) {
            var root = branch.getMutableQuery();
            roots.put(root.mergedRenderOrder(), root);
        }
        return preparePlan(mode, branches, List.copyOf(roots.values()), 0);
    }

    private void collectBranches(List<ConfigurableRootQueryImpl<?, ?>> branches) {
        for (var branch : queries) {
            if (branch instanceof ConfigurableRootQueryImpl<?, ?> configurable) {
                branches.add(configurable);
            } else if (branch instanceof MergedTypedRootQueryImpl<?> merged) {
                merged.collectBranches(branches);
            } else {
                throw new IllegalArgumentException("Unsupported merged query branch");
            }
        }
    }

    private QueryPlan<R> preparePlan(
            QueryRenderMode mode, List<ConfigurableRootQueryImpl<?, ?>> branches,
            List<MutableRootQueryImpl<?>> roots, int index
    ) {
        if (index < roots.size()) {
            synchronized (roots.get(index)) {
                return preparePlan(mode, branches, roots, index + 1);
            }
        }
        var context = new AstContext(sqlClient, mode);
        for (var branch : branches) {
            branch.prepareAnalyzer(context);
        }
        var result = preExecute(SqlBuilder.withVariablePositions(context));
        return new QueryPlan<>(
                result.get_1(), result.get_2(), result.get_3(),
                selections, tupleCreator, ExecutionPurpose.QUERY, forUpdate
        );
    }

    private Tuple3<String, List<Object>, List<Integer>> preExecute(SqlBuilder builder) {
        builder.setQueryAnalysis(QueryAnalyzer.analyze(builder.getAstContext(), this));
        renderTo(builder);
        return builder.build();
    }

    @Override
    public void accept(@NotNull AstVisitor visitor) {
        for (TypedQueryImplementor query : queries) {
            query.accept(visitor);
        }
    }

    @Override
    public void collectSelectionJoinRequirements(SelectionJoinRequirementCollector collector) {
        for (TypedQueryImplementor query : queries) {
            query.collectSelectionJoinRequirements(collector);
        }
    }

    @Override
    public void renderTo(@NotNull AbstractSqlBuilder<?> builder) {
        builder.enter('?' + operator + '?');
        for (int i = 0; i < queries.length; i++) {
            TypedQueryImplementor query = queries[i];
            builder.separator();
            query.renderAsMergedOperand(builder, i == 0);
        }
        builder.leave();
    }

    @Override
    public boolean hasVirtualPredicate() {
        for (TypedQueryImplementor query : queries) {
            if (query.hasVirtualPredicate()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Ast resolveVirtualPredicate(AstContext ctx) {
        for (int i = 0; i < queries.length; i++) {
            queries[i] = ctx.resolveVirtualPredicate(queries[i]);
        }
        return this;
    }

    @Override
    public List<Selection<?>> getSelections() {
        return selections;
    }

    @Override
    public TupleCreator<?> getTupleCreator() {
        return tupleCreator;
    }

    @Override
    public ReactiveJSqlClientImplementor getSqlClient() {
        return sqlClient;
    }

    @Override
    public ForUpdate getForUpdate() {
        return null;
    }

    @Override
    public TypedRootQuery<R> withLimit(int limit) {
        return this;
    }
}
