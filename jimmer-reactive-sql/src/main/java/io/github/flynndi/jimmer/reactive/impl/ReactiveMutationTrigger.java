package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.mutation.UpdatePlan;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.event.EntityListener;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Transaction triggers for direct updates, following MutableUpdateImpl's old/write/new sequence. */
final class ReactiveMutationTrigger {

    static CompletionStage<Integer> execute(
            StatementExecution statements, ReactiveJSqlClientImplementor client,
            UpdatePlan<?> plan, QueryPlan<?> oldRows, List<EntityListener<ImmutableSpi>> listeners
    ) {
        statements.checkTransaction(true);
        var type = plan.type();
        return readRows(statements, client, oldRows, type).thenCompose(before -> {
            if (before.isEmpty()) {
                return CompletableFuture.completedFuture(0);
            }
            var ids = before.keySet();
            var update = plan.render(ids);
            return statements.update(update.get_1(), update.get_3(), update.get_2(), ExecutionPurpose.UPDATE).thenCompose(count -> {
                if (count == 0) {
                    return CompletableFuture.completedFuture(0);
                }
                return readRows(statements, client, plan.newRows(ids), type).thenApply(after -> {
                    if (!after.keySet().equals(ids)) {
                        throw new ExecutionException("The updated rows no longer match the locked IDs of " + type);
                    }
                    // Validate and materialize every snapshot before a listener observes the first event.
                    var events = new ArrayList<EntityEvent<ImmutableSpi>>();
                    for (var entry : before.entrySet()) {
                        var event = new EntityEvent<>(entry.getValue(), after.get(entry.getKey()), null);
                        if (type.getSelectableProps().values().stream().anyMatch(event::isChanged)) {
                            events.add(event);
                        }
                    }
                    for (var event : events) {
                        notifyListeners(statements, listeners, event);
                    }
                    return count;
                });
            });
        });
    }

    private static CompletionStage<Map<Object, ImmutableSpi>> readRows(
            StatementExecution statements, ReactiveJSqlClientImplementor client, QueryPlan<?> query, ImmutableType type
    ) {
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

    /** Jimmer delivers one event to its listeners in registration order and propagates the first failure. */
    private static void notifyListeners(StatementExecution statements,
            List<EntityListener<ImmutableSpi>> listeners, EntityEvent<ImmutableSpi> event) {
        Throwable first = null;
        for (var listener : listeners) {
            statements.checkCancelled();
            try {
                listener.onChange(event);
            } catch (RuntimeException | Error ex) {
                if (first == null) {
                    first = ex;
                }
            }
        }
        if (first instanceof RuntimeException failure) {
            throw failure;
        }
        if (first instanceof Error error) {
            throw error;
        }
    }
}
