package io.github.flynndi.jimmer.reactive.impl;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.mutation.UpdatePlan;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

/** Transaction snapshots and delivery on the mutation connection. */
final class ReactiveMutationTrigger {

    static CompletionStage<Integer> execute(
            StatementExecution statements, ReactiveJSqlClientImplementor client,
            UpdatePlan<?> plan, QueryPlan<?> oldRows) {
        statements.checkTransaction(true);
        var type = plan.type();
        return readRows(statements, client, oldRows, type).thenCompose(before -> {
            if (before.isEmpty()) {
                return CompletableFuture.completedFuture(0);
            }
            var ids = before.keySet();
            var update = plan.render(ids);
            return statements.update(update.get_1(), update.get_3(), update.get_2(), ExecutionPurpose.UPDATE)
                    .thenCompose(count -> {
                        if (count == 0) {
                            return CompletableFuture.completedFuture(0);
                        }
                        return readRows(statements, client, plan.newRows(ids), type).thenApply(after -> {
                            if (!after.keySet().equals(ids)) {
                                throw new ExecutionException("The updated rows no longer match the locked IDs of " + type);
                            }
                            boolean complete = statements.cacheTriggers() != null && count == ids.size() &&
                                    type.getSelectableReferenceProps().values().stream().allMatch(
                                            prop -> ids.stream().allMatch(id -> before.get(id).__isLoaded(prop.getId()) &&
                                                    after.get(id).__isLoaded(prop.getId())));
                            var triggers = complete ? statements.cacheTriggers() : client.getTriggers(true);
                            before.forEach((id, oldRow) -> {
                                statements.checkCancelled();
                                triggers.fireEntityTableChange(oldRow, after.get(id), null);
                            });
                            return count;
                        });
                    });
        });
    }

    private static CompletionStage<Map<Object, ImmutableSpi>> readRows(
            StatementExecution statements, ReactiveJSqlClientImplementor client, QueryPlan<?> query, ImmutableType type) {
        return statements.select(query).thenApply(result -> {
            var rows = new LinkedHashMap<Object, ImmutableSpi>();
            var idProp = type.getIdProp().getId();
            for (var entity : QueryRows.read(client, query, result)) {
                var row = (ImmutableSpi) entity;
                if (rows.put(row.__get(idProp), row) != null) {
                    throw new ExecutionException("Duplicate ID in transaction trigger snapshot for " + type);
                }
            }
            return rows;
        });
    }

    // Entity deletion and collection replacement can both detach, archive or physically remove children.
    static CompletionStage<Integer> disconnect(
            StatementExecution statements, ReactiveJSqlClientImplementor client, ImmutableType type,
            Collection<?> ids, boolean physical, Supplier<CompletionStage<Integer>> write) {
        // A preceding cascade may already have removed overlapping IDs. Read just before this write.
        return readRows(statements, client, type, ids, true).thenCompose(before -> write.get().thenCompose(count -> {
            if (count == 0)
                return CompletableFuture.completedFuture(0);
            if (physical) {
                if (count != before.size()) {
                    throw new ExecutionException("Delete count does not match locked rows of " + type);
                }
                before.values().forEach(row -> fire(statements, client, row, null));
                return CompletableFuture.completedFuture(count);
            }
            return fireChanges(statements, client, type, before, before.keySet()).thenApply(unused -> count);
        }));
    }

    static CompletionStage<Void> fireChanges(
            StatementExecution statements, ReactiveJSqlClientImplementor client, ImmutableType type,
            Map<Object, ImmutableSpi> before, Collection<?> ids) {
        return readRows(statements, client, type, ids, false).thenAccept(after -> {
            if (after.size() != ids.size() || !after.keySet().containsAll(ids)) {
                throw new ExecutionException("Missing updated rows in transaction snapshot of " + type);
            }
            ids.forEach(id -> fire(statements, client, before.get(id), after.get(id)));
        });
    }

    static void fire(
            StatementExecution statements, ReactiveJSqlClientImplementor client,
            ImmutableSpi oldRow, ImmutableSpi newRow) {
        if (!client.hasTransactionListeners((oldRow != null ? oldRow : newRow).__type()))
            return;
        statements.checkCancelled();
        client.getTriggers(true).fireEntityTableChange(oldRow, newRow, null);
    }

    // Snapshot by primary key, including rows hidden by filters after a foreign key or marker changes.
    static CompletionStage<Map<Object, ImmutableSpi>> readRows(
            StatementExecution statements, ReactiveJSqlClientImplementor client,
            ImmutableType type, Collection<?> ids, boolean lock) {
        statements.checkTransaction(true);
        if (ids.isEmpty())
            return CompletableFuture.completedFuture(Map.of());
        var query = new MutableRootQueryImpl<Table<?>>(client, type,
                ExecutionPurpose.command(QueryReason.TRIGGER), FilterLevel.IGNORE_ALL);
        Table<?> table = query.getTable();
        var id = table.<Object> getId();
        query.where(id.in(new ArrayList<>(ids))).orderBy(id.asc());
        var selection = query.select(table);
        return readRows(statements, client, lock ? QueryPlan.prepare(selection.forUpdate()) : QueryPlan.prepare(selection),
                type);
    }
}
