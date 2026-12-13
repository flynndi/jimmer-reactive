// Jimmer Reactive: Retain MutableUpdate's assignment semantics for single-table reactive execution.
package org.babyfish.jimmer.sql.ast.impl.mutation;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.impl.Ast;
import org.babyfish.jimmer.sql.ast.impl.LiteralExpressionImplementor;
import org.babyfish.jimmer.sql.ast.impl.Literals;
import org.babyfish.jimmer.sql.ast.impl.Variables;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.table.TableUtils;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.ast.table.spi.PropExpressionImplementor;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.ast.tuple.Tuple3;
import org.babyfish.jimmer.sql.meta.ColumnDefinition;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;
import org.jspecify.annotations.Nullable;

public final class UpdatePlan<T extends Table<?>> {

    private record Assignment(ImmutableProp prop, Expression<?> value) {
    }

    private final ReactiveJSqlClientImplementor client;
    private final MutableRootQueryImpl<T> template;
    private final Map<String, Assignment> assignments = new LinkedHashMap<>();

    public UpdatePlan(MutableRootQueryImpl<T> template) {
        this.client = template.getSqlClient();
        this.template = template;
    }

    public T table() {
        return template.getTable();
    }

    public ImmutableType type() {
        return template.getType();
    }

    public void where(Predicate... predicates) {
        template.where(predicates);
    }

    public <X> void set(PropExpression<X> path, Expression<X> value) {
        template.validateMutable();
        var expr = (PropExpressionImplementor<X>) path;
        var target = expr.getTable();
        var prop = expr.getProp();
        // A reference ID on the immediate joined table is stored in the root's foreign key.
        if (prop.isId() && TableUtils.parent(target) == table() &&
                !TableUtils.isInverse(target) && TableUtils.joinProp(target) != null) {
            prop = TableUtils.joinProp(target);
            target = table();
        }
        if (target != table() || !prop.isColumnDefinition()) {
            throw new IllegalArgumentException("An update assignment must target a column of the root table: " + path);
        }
        var strategy = client.getMetadataStrategy();
        var partial = expr.getPartial(strategy);
        String column;
        if (partial != null && !partial.isEmbedded() && partial.size() == 1 && prop == expr.getProp()) {
            column = partial.name(0);
        } else if (partial == null && prop.getStorage(strategy) instanceof SingleColumn storage) {
            column = storage.getName();
        } else {
            throw new IllegalArgumentException("An update assignment must target a single column: " + path);
        }
        if (assignments.containsKey(column)) {
            throw new IllegalStateException("Cannot update same column twice: " + column);
        }
        Literals.bind(value, path);
        assignments.put(column, new Assignment(expr.getDeepestProp(), value));
    }

    public boolean hasAssignments() {
        return !assignments.isEmpty();
    }

    public boolean updatesId() {
        ColumnDefinition idStorage = type().getIdProp().getStorage(client.getMetadataStrategy());
        for (String idColumn : idStorage) {
            if (assignments.containsKey(idColumn)) {
                return true;
            }
        }
        return false;
    }

    public QueryPlan<?> oldRows() {
        var root = MutationQuerySupport.executionQuery(template);
        root.orderBy(table().getId().asc());
        var select = root.select((Table<?>) table()).forUpdate();
        MutationQuerySupport.prepare(root, assignmentValues());
        return QueryPlan.prepare(select);
    }

    public QueryPlan<?> newRows(Collection<?> ids) {
        var query = byIds(ids);
        T table = query.getTable();
        query.orderBy(table.getId().asc());
        return QueryPlan.prepare(query.select((Table<?>) table));
    }

    public Tuple3<String, List<Object>, List<Integer>> render(@Nullable Collection<?> ids) {
        // The SET expressions of a KSP statement are bound to its original table.
        // Once the matching rows are locked, only their IDs belong in the update predicate.
        boolean bound = ids != null && !(table() instanceof TableProxy<?>);
        var query = ids == null || bound ? MutationQuerySupport.executionQuery(template) : byIds(ids);
        var lockedIds = bound ? table().getId().in(new ArrayList<>(ids)) : null;
        return MutationQuerySupport.render(query, assignmentValues(), lockedIds, (builder, alias) -> {
            builder.sql("update ").sql(type().getTableName(client.getMetadataStrategy()))
                    .sql(client.getDialect().isUpdateNeedsAsKeyword() ? " as " : " ").sql(alias);
            builder.enter(SqlBuilder.ScopeType.SET);
            assignments.forEach((column, assignment) -> {
                builder.separator().sql(column).sql(" = ");
                if (assignment.value() instanceof LiteralExpressionImplementor<?> literal) {
                    builder.variable(Variables.process(literal.getValue(), assignment.prop(), client));
                } else {
                    ((Ast) assignment.value()).renderTo(builder);
                }
            });
            builder.leave();
        });
    }

    private List<Expression<?>> assignmentValues() {
        return assignments.values().stream().<Expression<?>> map(Assignment::value).toList();
    }

    private MutableRootQueryImpl<T> byIds(Collection<?> ids) {
        MutableRootQueryImpl<T> query = table() instanceof TableProxy<?> proxy
                ? new MutableRootQueryImpl<>(client, proxy, ExecutionPurpose.UPDATE, FilterLevel.IGNORE_ALL)
                : new MutableRootQueryImpl<>(client, type(), ExecutionPurpose.UPDATE, FilterLevel.IGNORE_ALL);
        T table = query.getTable();
        query.where(table.getId().in(new ArrayList<>(ids)));
        return query;
    }
}
