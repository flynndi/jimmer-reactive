package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.impl.Ast;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.TableUsageCollector;
import org.babyfish.jimmer.sql.ast.impl.table.RealTable;
import org.babyfish.jimmer.sql.ast.impl.table.TableImplementor;
import org.babyfish.jimmer.sql.ast.impl.table.TableUtils;
import org.babyfish.jimmer.sql.ast.query.TypedSubQuery;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.ast.tuple.Tuple3;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;

import java.util.Collection;
import java.util.List;
import java.util.function.BiConsumer;

/** Single-table mutation rendering with the same predicates, filters and bindings as a Jimmer query. */
public final class MutationQuerySupport {

    private MutationQuerySupport() {}

    public static <T extends TableProxy<?>> MutableRootQueryImpl<T> query(
            ReactiveJSqlClientImplementor client, T table, ExecutionPurpose purpose
    ) {
        if (table.__baseTableOwner() != null || table.__parent() != null ||
                table.getImmutableType().getInheritanceInfo() != null) {
            throw new UnsupportedOperationException("Direct mutations require a single root entity table");
        }
        return new MutableRootQueryImpl<>(client, table, purpose, FilterLevel.DEFAULT);
    }

    /** Freeze the user's DSL. Apply contextual filters only to the fresh execution query. */
    public static <T extends TableProxy<?>> MutableRootQueryImpl<T> executionQuery(MutableRootQueryImpl<T> template) {
        synchronized (template) {
            var client = template.getSqlClient();
            T table = template.getTable();
            var query = new MutableRootQueryImpl<T>(client, table, template.getPurpose(), FilterLevel.DEFAULT);
            return query.where(template.getPredicate(new AstContext(client)));
        }
    }

    public static Tuple3<String, List<Object>, List<Integer>> render(
            MutableRootQueryImpl<?> query, Collection<? extends Expression<?>> assignmentValues,
            BiConsumer<SqlBuilder, String> renderTargetAndSet
    ) {
        var ctx = prepare(query, assignmentValues);
        ctx.pushStatement(query);
        try {
            var builder = SqlBuilder.withVariablePositions(ctx);
            renderTargetAndSet.accept(builder, builder.alias(query.getTableLikeImplementor().realTable(ctx)));
            var where = query.getPredicate(ctx);
            if (where != null) {
                builder.enter(SqlBuilder.ScopeType.WHERE);
                ((Ast) where).renderTo(builder);
                builder.leave();
            }
            return builder.build();
        } finally {
            ctx.popStatement();
        }
    }

    static AstContext prepare(MutableRootQueryImpl<?> query, Collection<? extends Expression<?>> assignmentValues) {
        var ctx = new AstContext(query.getSqlClient());
        if (!query.isFrozen()) {
            query.applyVirtualPredicates(ctx);
            query.applyGlobalFilters(ctx, query.getContext().getFilterLevel(), null);
            query.freeze(ctx);
        }
        ctx.pushStatement(query);
        try {
            var root = query.getTableLikeImplementor().realTable(ctx);
            var visitor = new TableUsageCollector(ctx) {
                @Override
                public void visitTableReference(RealTable table, ImmutableProp prop, boolean rawId) {
                    if (table != root && !(table.getParent() == root && prop != null && prop.isId() &&
                            table.getTableLikeImplementor() instanceof TableImplementor<?> joined &&
                            !joined.isInverse() && joined.getJoinProp() != null && joined.getJoinProp().isColumnDefinition() &&
                            (rawId || TableUtils.isRawIdAllowed(joined, query.getSqlClient())))) {
                        throw new UnsupportedOperationException("Direct mutations do not support joined table references");
                    }
                    super.visitTableReference(table, prop, rawId);
                }

                @Override
                public boolean visitSubQuery(TypedSubQuery<?> subQuery) {
                    throw new UnsupportedOperationException("Direct mutations do not support subqueries");
                }
            };
            visitor.visitStatement(query);
            for (var value : assignmentValues) {
                ((Ast) value).accept(visitor);
            }
            for (var predicate : query.unfrozenPredicates()) {
                ((Ast) predicate).accept(visitor);
            }
            var usages = visitor.toTableUsages();
            usages.applyUsedStatesTo(ctx);
            usages.allocateAndBindAliases(ctx);
            return ctx;
        } finally {
            ctx.popStatement();
        }
    }
}
