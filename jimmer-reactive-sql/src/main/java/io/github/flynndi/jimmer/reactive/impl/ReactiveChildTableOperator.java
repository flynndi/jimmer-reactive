package io.github.flynndi.jimmer.reactive.impl;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.render.ComparisonPredicates;
import org.babyfish.jimmer.sql.ast.impl.value.ValueGetter;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;
import org.babyfish.jimmer.sql.filter.impl.LogicalDeletedFilterProvider;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.runtime.*;

/** Child-table operations for entity deletion and for bigint collection saves. */
record ReactiveChildTableOperator(ReactiveJSqlClientImplementor client, ImmutableProp list, DissociateAction action,
        boolean trigger) {

    static DissociateAction dissociation(ReactiveJSqlClientImplementor client, DissociateAction action) {
        return action != DissociateAction.NONE ? action
                : client.isDefaultDissociationActionCheckable() ? DissociateAction.CHECK : DissociateAction.LAX;
    }

    static QueryPlan<Object> findDisconnectingIds(
            ReactiveJSqlClientImplementor client, ImmutableProp backProp, List<Object> parentIds,
            boolean checking, boolean logical, boolean lock) {
        var query = new MutableRootQueryImpl<Table<?>>(client, backProp.getDeclaringType(),
                ExecutionPurpose.delete(checking ? QueryReason.CHECKING : QueryReason.NONE),
                FilterLevel.IGNORE_ALL);
        Table<?> table = query.getTable();
        if (logical) {
            query.where(LogicalDeletedFilterProvider.notDeleted(table, backProp.getDeclaringType().getLogicalDeletedInfo()));
        }
        var fk = table.getAssociatedId(backProp);
        query.where(parentIds.size() == 1 ? fk.eq(parentIds.getFirst()) : fk.in(parentIds));
        var ids = query.select(table.<Object> getId());
        if (checking)
            return QueryPlan.prepare(ids.limit(1));
        return QueryPlan.prepare(lock ? ids.forUpdate() : ids);
    }

    static SqlBuilder setNull(
            ReactiveJSqlClientImplementor client, ImmutableProp backProp, List<Object> parentIds, boolean parentLogical,
            List<Object> lockedIds) {
        if (!backProp.isNullable() || backProp.isInputNotNull()) {
            throw new IllegalArgumentException("SET_NULL requires a nullable reference accepting null input: " + backProp);
        }
        var type = backProp.getDeclaringType();
        var fk = ValueGetter.valueGetters(client, backProp);
        var sql = SqlBuilder.withVariablePositions(new AstContext(client));
        sql.sql("update ").sql(type.getTableName(client.getMetadataStrategy())).enter(SqlBuilder.ScopeType.SET);
        for (var column : fk)
            sql.separator().sql(column).sql(" = null");
        sql.leave().enter(SqlBuilder.ScopeType.WHERE);
        ComparisonPredicates.renderIn(false, false, fk, parentIds, sql);
        if (lockedIds != null) {
            var id = ValueGetter.valueGetters(client, type.getIdProp());
            ComparisonPredicates.renderIn(false, false, id, lockedIds, sql.separator());
        }
        // Historical rows still hold a real FK, so a physical parent delete must detach those too.
        if (type.getLogicalDeletedInfo() != null &&
                (parentLogical || !backProp.isTargetForeignKeyReal(client.getMetadataStrategy()))) {
            sql.separator().logicalDeleteFilter(type.getLogicalDeletedInfo(), null);
        }
        return sql.leave();
    }

    CompletionStage<Set<Long>> existingChildren(StatementExecution statements, long owner, Set<Long> retained,
            boolean replace) {
        // After a competing replacement commits, READ COMMITTED needs a fresh statement to see its changes.
        var lock = (replace || !retained.isEmpty()) && statements.connection().isTransactionActive()
                ? lockOwner(statements, owner)
                : CompletableFuture.<Void> completedFuture(null);
        boolean readAll = action == DissociateAction.CHECK || action != DissociateAction.LAX && selectIdsFirst();
        if (!readAll && retained.isEmpty()) {
            return lock.thenApply(ignored -> Set.of());
        }
        return lock.thenCompose(ignored -> {
            var query = ownershipQuery(list.getTargetType());
            Table<?> table = query.getTable();
            var id = table.<Long> getId();
            query.where(table.<Long> getAssociatedId(list.getMappedBy()).eq(owner));
            if (!readAll) {
                query.where(id.in(retained));
            }
            var selected = query.select(id);
            boolean lockChildren = trigger || !retained.isEmpty() && statements.connection().isTransactionActive();
            return statements.select(QueryPlan.prepare(lockChildren ? selected.forUpdate() : selected)).thenApply(result -> {
                Set<Long> ids = new LinkedHashSet<>();
                for (var row : result.rows()) {
                    ids.add((Long) row.get(0));
                }
                return ids;
            });
        });
    }

    private CompletionStage<Void> lockOwner(StatementExecution statements, long owner) {
        var query = ownershipQuery(list.getDeclaringType());
        Table<?> table = query.getTable();
        var id = table.<Long> getId();
        var plan = QueryPlan.prepare(query.where(id.eq(owner)).select(id).forUpdate());
        return statements.select(plan).thenAccept(rows -> {
            if (rows.rows().size() != 1) {
                throw new IllegalStateException("Missing parent for " + list);
            }
        });
    }

    private MutableRootQueryImpl<Table<?>> ownershipQuery(ImmutableType type) {
        return new MutableRootQueryImpl<>(client, type, ExecutionPurpose.MUTATE, FilterLevel.IGNORE_ALL);
    }

    CompletionStage<Set<Long>> transfer(StatementExecution statements, long owner, MutationPath path, Set<Long> moved) {
        if (moved.isEmpty()) {
            return CompletableFuture.completedFuture(Set.of());
        }
        if (!ChildSaves.isTransferable(client, list)) {
            // A missing target is ignored unless ID-only checking was enabled. A null FK is still a frozen FK.
            var query = new MutableRootQueryImpl<Table<?>>(client, list.getTargetType(), ExecutionPurpose.MUTATE,
                    FilterLevel.IGNORE_USER_FILTERS);
            Table<?> table = query.getTable();
            var id = table.<Long> getId();
            var plan = QueryPlan.prepare(query.where(id.in(moved)).select(id).limit(1));
            return statements.select(plan).thenApply(result -> {
                if (!result.rows().isEmpty()) {
                    throw new SaveException.TargetIsNotTransferable(path,
                            "Cannot move child " + result.rows().getFirst().get(0) + " to " + list);
                }
                return Set.of();
            });
        }
        if (!trigger)
            return move(statements, owner, moved);
        return ReactiveMutationTrigger.readRows(statements, client, list.getTargetType(), moved, true).thenCompose(before -> {
            moved.retainAll(before.keySet());
            if (moved.isEmpty())
                return CompletableFuture.completedFuture(Set.of());
            return move(statements, owner, moved).thenCompose(
                    ids -> ReactiveMutationTrigger.fireChanges(statements, client, list.getTargetType(), before, ids)
                            .thenApply(ignored -> ids));
        });
    }

    private CompletionStage<Set<Long>> move(StatementExecution statements, long owner, Set<Long> moved) {
        // UPDATE locks the target rows and returns only IDs actually moved, including when another session deleted one.
        var sql = SqlBuilder.withVariablePositions(new AstContext(client));
        var type = list.getTargetType();
        var strategy = client.getMetadataStrategy();
        sql.sql("update ").sql(type.getTableName(strategy)).sql(" set ").sql(fkColumn()).sql(" = ").rawVariable(owner)
                .sql(" where ");
        renderIds(sql, moved, false);
        sql.sql(" returning ").sql(type.getIdProp().<SingleColumn> getStorage(strategy).getName());
        var plan = sql.build();
        return statements.select(plan.get_1(), plan.get_3(), plan.get_2()).thenApply(result -> {
            Set<Long> transferred = new LinkedHashSet<>();
            for (var row : result.rows()) {
                transferred.add((Long) row.get(0));
            }
            return transferred;
        });
    }

    CompletionStage<Integer> disconnect(StatementExecution statements, long owner, Set<Long> stale, List<ImmutableSpi> kept) {
        if (action != DissociateAction.SET_NULL && action != DissociateAction.DELETE || selectIdsFirst() && stale.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        var sql = SqlBuilder.withVariablePositions(new AstContext(client));
        var type = list.getTargetType();
        var strategy = client.getMetadataStrategy();
        var info = type.getLogicalDeletedInfo();
        boolean logically = info != null && action == DissociateAction.DELETE &&
                (client.isDissociationLogicalDeleteEnabled() || !list.getMappedBy().isTargetForeignKeyReal(strategy));
        if (action == DissociateAction.SET_NULL) {
            sql.sql("update ").sql(type.getTableName(strategy)).sql(" set ").sql(fkColumn()).sql(" = null");
        } else if (logically) {
            sql.sql("update ").sql(type.getTableName(strategy)).sql(" set ").logicalDeleteAssignment(info, null, null);
        } else {
            sql.sql("delete from ").sql(type.getTableName(strategy));
        }
        sql.sql(" where ").sql(fkColumn()).sql(" = ").rawVariable(owner);
        if (selectIdsFirst()) {
            sql.sql(" and ");
            renderIds(sql, stale, false);
        } else if (!kept.isEmpty()) {
            sql.sql(" and ");
            renderIds(sql, kept.stream().map(Ids::idOf).toList(), true);
        }
        if (logically) {
            sql.sql(" and ").logicalDeleteFilter(info, null);
        }
        var plan = sql.build();
        if (!trigger)
            return statements.update(plan.get_1(), plan.get_3(), plan.get_2());
        return ReactiveMutationTrigger.disconnect(statements, client, type, stale,
                action == DissociateAction.DELETE && !logically,
                () -> statements.update(plan.get_1(), plan.get_3(), plan.get_2()));
    }

    private boolean selectIdsFirst() {
        // A leaf child table is at depth 1 in Jimmer's ChildTableOperator.
        return trigger || client.getMaxCommandJoinCount() < 1;
    }

    private String fkColumn() {
        return list.getMappedBy().<SingleColumn> getStorage(client.getMetadataStrategy()).getName();
    }

    private void renderIds(SqlBuilder sql, Collection<?> ids, boolean negative) {
        var getters = ValueGetter.valueGetters(client, list.getTargetType().getIdProp());
        ComparisonPredicates.renderIn(false, negative, getters, ids, sql);
    }
}
