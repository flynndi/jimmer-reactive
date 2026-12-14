package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.ast.mutation.AffectedTable;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

final class ScalarSaves<E> {

    private final E original;
    private final ScalarSaveSql plan;
    private final @Nullable SaveResultFetch<E> projection;

    private ScalarSaves(E original, ScalarSaveSql plan, @Nullable SaveResultFetch<E> projection) {
        this.original = original;
        this.plan = plan;
        this.projection = projection;
    }

    static <E> ScalarSaves<E> prepare(
            ReactiveJSqlClientImplementor client, E entity, ReactiveSaveOptions options,
            @Nullable SaveResultFetch<E> projection) {
        var plan = new ScalarSaveSql(client, (ImmutableSpi) entity, options,
                projection != null ? projection.returning() : List.of());
        return new ScalarSaves<>(entity, plan, projection);
    }

    boolean needsTransaction() {
        return plan.needsTransaction();
    }

    CompletionStage<SimpleSaveResult<E>> execute(StatementExecution statements) {
        if (plan.mode == SaveMode.INSERT_ONLY || plan.match == null) {
            return write(statements, false);
        }
        if (plan.mode == SaveMode.UPDATE_ONLY && plan.hasId && plan.hasAssignments() &&
                (projection != null || plan.entity.__type().getInheritanceInfo() != null)) {
            return executeResolved(statements, plan.entity.__get(plan.id.prop().getId()));
        }
        if (!plan.needsLookup()) {
            return write(statements, true);
        }
        return statements.select(plan.lookup()).thenCompose(result -> {
            var row = optionalRow(result);
            if (row != null && plan.discriminatorGuard != null &&
                    !plan.discriminatorGuard.get(plan.entity).equals(row.get(1))) {
                return CompletableFuture.completedFuture(rejected());
            }
            return executeResolved(statements, row == null ? null : requiredId(row));
        });
    }

    CompletionStage<SimpleSaveResult<E>> executeIntercepted(StatementExecution statements, SaveInterceptors.Change<E> change) {
        return change.rejected() ? CompletableFuture.completedFuture(rejected())
                : executeResolved(statements, change.existingId());
    }

    // Once a callback has seen an original, a concurrent change cannot silently switch the operation.
    private CompletionStage<SimpleSaveResult<E>> executeResolved(StatementExecution statements, @Nullable Object id) {
        if (id == null) {
            if (plan.mode == SaveMode.UPDATE_ONLY) {
                if (plan.expectedVersion != null)
                    throw optimisticLock();
                return CompletableFuture.completedFuture(rejected());
            }
            // A locked lookup must not turn a conflicting insert into an update of another key.
            return write(statements, plan.mode != SaveMode.INSERT_ONLY && !plan.needsTransaction() && plan.canUpsert());
        }
        if (plan.mode == SaveMode.INSERT_IF_ABSENT) {
            return CompletableFuture.completedFuture(rejected());
        }
        if (!plan.hasAssignments()) {
            return CompletableFuture.completedFuture(result(id, null, 0));
        }
        var update = plan.update(id);
        if (!plan.returning.isEmpty()) {
            return statements.select(update.sql(), update.positions(), update.args())
                    .thenCompose(rows -> optionalRow(rows) == null ? missedUpdate(statements)
                            : CompletableFuture.completedFuture(returned(rows)));
        }
        return statements.update(update.sql(), update.positions(), update.args()).thenCompose(count -> {
            if (count == 0 && plan.expectedVersion == null && !plan.client.getDialect().isUpdateReturningSupported()) {
                // Changed-row counts can be zero for a successful assignment of the current value.
                return statements.select(plan.lookup()).thenApply(rows -> {
                    var row = optionalRow(rows);
                    return row != null && id.equals(requiredId(row)) && (plan.discriminatorGuard == null ||
                            plan.discriminatorGuard.get(plan.entity).equals(row.get(1))) ? result(id, null, 0) : rejected();
                });
            }
            if (count == 0)
                return missedUpdate(statements);
            if (count != 1)
                throw new ExecutionException("Single-row UPDATE affected " + count + " rows");
            return CompletableFuture.completedFuture(
                    result(id, plan.expectedVersion != null ? Math.incrementExact(plan.expectedVersion) : null, 1));
        });
    }

    private CompletionStage<SimpleSaveResult<E>> missedUpdate(StatementExecution statements) {
        if (plan.expectedVersion != null)
            throw optimisticLock();
        return plan.mode == SaveMode.UPDATE_ONLY ? CompletableFuture.completedFuture(rejected())
                : write(statements, plan.canUpsert());
    }

    private SimpleSaveResult<E> returned(ReactiveResultSet rows) {
        requiredId(rows.rows().getFirst());
        return new SimpleSaveResult<>(Map.of(AffectedTable.of(plan.entity.__type()), 1), original,
                projection.read(original, rows, plan.returning));
    }

    private CompletionStage<SimpleSaveResult<E>> write(StatementExecution statements, boolean upsert) {
        if (!upsert)
            return statements.insert(plan.insert(), this::written);
        var sql = plan.upsert();
        if (!plan.client.getDialect().isUpsertReturningSupported())
            return upsertByCount(statements, sql);
        return statements.select(sql.sql(), sql.positions(), sql.args()).thenApply(result -> {
            var row = optionalRow(result);
            if (row == null) {
                if (plan.mode == SaveMode.INSERT_IF_ABSENT)
                    return rejected();
                if (plan.expectedVersion != null)
                    throw optimisticLock();
                if (plan.discriminatorGuard != null)
                    return rejected();
                if (plan.hasId && !plan.hasAssignments()) {
                    return result(plan.entity.__get(plan.id.prop().getId()), null, 0);
                }
                throw new ExecutionException("Single-row INSERT ... RETURNING returned no row");
            }
            return written(requiredId(row), result);
        });
    }

    private SimpleSaveResult<E> written(Object id, ReactiveResultSet rows) {
        if (!plan.returning.isEmpty())
            return returned(rows);
        Integer version = null;
        if (plan.version != null) {
            if (rows.rows().isEmpty())
                version = plan.expectedVersion == null ? 0 : plan.expectedVersion;
            else
                version = (Integer) rows.rows().getFirst().get(1);
            if (version == null)
                throw new ExecutionException("Expected a non-null version");
        }
        return result(id, version, 1);
    }

    private CompletionStage<SimpleSaveResult<E>> upsertByCount(StatementExecution statements, ScalarSaveSql.Statement sql) {
        return statements.update(sql.sql(), sql.positions(), sql.args()).thenCompose(count -> {
            // MySQL reports 2 for the update arm of a single-row ON DUPLICATE KEY.
            if (count < 0 || count > 2)
                throw new ExecutionException("Single-row UPSERT affected " + count + " rows");
            int changed = count == 0 ? 0 : 1;
            if (plan.hasId)
                return CompletableFuture.completedFuture(result(plan.entity.__get(plan.id.prop().getId()), null, changed));
            // The write owns the key lock until the caller's transaction completes.
            return statements.select(plan.lookup()).thenApply(rows -> {
                var row = optionalRow(rows);
                if (row == null)
                    throw new ExecutionException("Missing UPSERT row for " + plan.match.prop());
                return result(requiredId(row), null, changed);
            });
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
            if (version != null)
                draft.__set(plan.version.prop().getId(), version);
            return ctx.resolveObject(original);
        });
        return new SimpleSaveResult<>(count == 0 ? Map.of() : Map.of(AffectedTable.of(plan.entity.__type()), count),
                original, modified);
    }

    private static ReactiveResultSet.@Nullable Row optionalRow(ReactiveResultSet result) {
        if (result.rows().size() > 1)
            throw new ExecutionException("Single-row save matched multiple rows");
        return result.rows().isEmpty() ? null : result.rows().getFirst();
    }

    private Object requiredId(ReactiveResultSet.Row row) {
        return StatementExecution.generatedId(plan.id.prop(), row.get(0));
    }
}
