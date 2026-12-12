package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.ast.impl.mutation.GeneratedIds;
import org.babyfish.jimmer.sql.ast.mutation.AffectedTable;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ScalarSaves<E> {

    private final E original;
    private final ScalarSaveSql plan;

    private ScalarSaves(E original, ScalarSaveSql plan) {
        this.original = original;
        this.plan = plan;
    }

    static <E> ScalarSaves<E> prepare(ReactiveJSqlClientImplementor client, E entity, SaveMode mode) {
        return new ScalarSaves<>(entity, new ScalarSaveSql(client, (ImmutableSpi) entity, mode));
    }

    CompletionStage<SimpleSaveResult<E>> execute(StatementExecution statements) {
        if (plan.mode == SaveMode.INSERT_ONLY || plan.match == null) {
            return write(statements, false);
        }
        if (!plan.needsLookup()) {
            return write(statements, true);
        }
        return statements.select(plan.lookup()).thenCompose(result -> {
            var row = optionalRow(result);
            return executeResolved(statements, row == null ? null : requiredId(row));
        });
    }

    // Once a callback has seen an original, a concurrent change cannot silently switch the operation.
    CompletionStage<SimpleSaveResult<E>> executeResolved(StatementExecution statements, @Nullable Object id) {
        if (id == null) {
            if (plan.mode == SaveMode.UPDATE_ONLY) {
                if (plan.expectedVersion != null) throw optimisticLock();
                return CompletableFuture.completedFuture(rejected());
            }
            // A declared unique constraint lets PostgreSQL resolve a concurrent insert atomically.
            return write(statements, plan.mode != SaveMode.INSERT_ONLY && plan.hasConflictTarget());
        }
        if (plan.mode == SaveMode.INSERT_IF_ABSENT) {
            return CompletableFuture.completedFuture(rejected());
        }
        if (!plan.hasAssignments()) {
            return CompletableFuture.completedFuture(result(id, null, 0));
        }
        var update = plan.update(id);
        return statements.update(update.sql(), update.positions(), update.args()).thenCompose(count -> {
            if (count == 0) {
                if (plan.expectedVersion != null) throw optimisticLock();
                return plan.mode == SaveMode.UPDATE_ONLY
                        ? CompletableFuture.completedFuture(rejected())
                        : write(statements, plan.hasConflictTarget());
            }
            if (count != 1) throw new ExecutionException("Single-row UPDATE affected " + count + " rows");
            return CompletableFuture.completedFuture(
                    result(id, plan.expectedVersion != null ? Math.incrementExact(plan.expectedVersion) : null, 1)
            );
        });
    }

    private CompletionStage<SimpleSaveResult<E>> write(StatementExecution statements, boolean upsert) {
        var sql = plan.insert(upsert);
        return statements.select(sql.sql(), sql.positions(), sql.args()).thenApply(result -> {
            var row = optionalRow(result);
            if (row == null) {
                if (upsert && plan.mode == SaveMode.INSERT_IF_ABSENT) return rejected();
                if (upsert && plan.expectedVersion != null) throw optimisticLock();
                if (upsert && plan.hasId && !plan.hasAssignments()) {
                    return result(plan.entity.__get(plan.id.prop().getId()), null, 0);
                }
                throw new ExecutionException("Single-row INSERT ... RETURNING returned no row");
            }
            Integer version = plan.version == null ? null : (Integer) row.get(1);
            if (plan.version != null && version == null) throw new ExecutionException("Expected a non-null version");
            return result(requiredId(row), version, 1);
        });
    }

    private SaveException.OptimisticLockError optimisticLock() {
        var type = plan.entity.__type();
        return new SaveException.OptimisticLockError(MutationPath.root(type),
                "Cannot update " + type + " identified by " + plan.match.prop() + " = " +
                        plan.entity.__get(plan.match.prop().getId()) + " at version " + plan.expectedVersion);
    }

    private SimpleSaveResult<E> rejected() {
        return new SimpleSaveResult<>(Map.of(), original, original, false);
    }

    private SimpleSaveResult<E> result(Object id, @Nullable Integer version, int count) {
        E modified = Internal.requiresNewDraftContext(ctx -> {
            DraftSpi draft = ctx.toDraftObject(original);
            draft.__set(plan.id.prop().getId(), id);
            if (version != null) draft.__set(plan.version.prop().getId(), version);
            return ctx.resolveObject(original);
        });
        return new SimpleSaveResult<>(count == 0 ? Map.of() : Map.of(AffectedTable.of(plan.entity.__type()), count),
                original, modified);
    }

    private static ReactiveResultSet.@Nullable Row optionalRow(ReactiveResultSet result) {
        if (result.rows().size() > 1) throw new ExecutionException("Single-row save matched multiple rows");
        return result.rows().isEmpty() ? null : result.rows().getFirst();
    }

    private Object requiredId(ReactiveResultSet.Row row) {
        return GeneratedIds.requireValue(plan.id.prop(), row.get(0));
    }
}
