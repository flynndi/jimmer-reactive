package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.ast.impl.mutation.GeneratedIds;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.filter.impl.FilterManager;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.ReactiveTriggers;

/** All statements of one operation share the same connection and cancellation signal. */
record StatementExecution(ReactiveConnection connection, ReactiveExecutor executor, BooleanSupplier cancelled,
        @Nullable ReactiveSqlLog log, @Nullable FailureTranslation translation,
        @Nullable ReactiveTriggersImpl cacheTriggers) {

    StatementExecution(ReactiveConnection connection, ReactiveExecutor executor, BooleanSupplier cancelled,
            @Nullable ReactiveSqlLog log, @Nullable FailureTranslation translation) {
        this(connection, executor, cancelled, log, translation, null);
    }

    // Investigation must preserve the failed write as the translator's SQL, including for UNION plans.
    StatementExecution forInvestigation() {
        return translation == null ? this : new StatementExecution(connection, executor, cancelled, log, null);
    }

    <R> CompletionStage<R> mutate(ReactiveJSqlClientImplementor client, Supplier<CompletionStage<R>> work) {
        checkCancelled();
        var operator = client.getTransactionCacheOperator();
        if (operator == null)
            return work.get();
        // Cancellation or a listener failure can occur after the driver has changed a row.
        return operator.recordAll(connection).thenCompose(ignored -> {
            checkCancelled();
            return work.get();
        });
    }

    CompletionStage<Integer> mutateObserved(
            ReactiveJSqlClientImplementor client, @Nullable ImmutableProp source,
            Function<StatementExecution, CompletionStage<Integer>> work) {
        checkCancelled();
        var operator = client.getTransactionCacheOperator();
        if (operator == null || source == null || client.getCaches().isEmpty() || client.getCaches().hasResolverCaches() ||
                !(client.getFilters() instanceof FilterManager filters) || filters.hasConfiguredFilters() ||
                !(client.getTriggers(true) instanceof ReactiveTriggersImpl triggers) || !keysKnown(client, source)) {
            return mutate(client, () -> work.apply(this));
        }
        return operator.recordChanges(connection, cancelled, keys -> {
            checkCancelled();
            return work.apply(new StatementExecution(connection, executor, cancelled, log, translation,
                    new ReactiveTriggersImpl(triggers, keys)));
        });
    }

    private static boolean keysKnown(ReactiveJSqlClientImplementor client, ImmutableProp source) {
        var type = source.getDeclaringType();
        if (!type.isEntity() || type.getInheritanceInfo() != null)
            return false;
        if (!source.isId())
            return source.getTargetType().getInheritanceInfo() == null;
        // Changing a sort key or a logical-delete flag can change lists without any FK event.
        var entities = client.getEntityManager();
        return type.getLogicalDeletedInfo() == null && entities.getAllTypes(null).contains(type) &&
                entities.getAllBackProps(type).stream().noneMatch(p -> !p.getOrderedItems().isEmpty());
    }

    ReactiveTriggers triggers(ReactiveJSqlClientImplementor client) {
        return cacheTriggers != null ? cacheTriggers : client.getTriggers(true);
    }

    void checkTransaction(boolean required) {
        if (required && !connection.isTransactionActive()) {
            throw new IllegalStateException("This mutation requires an active transaction on the current connection");
        }
    }

    CompletionStage<ReactiveResultSet> select(QueryPlan<?> plan) {
        return select(plan.sql(), plan.variablePositions(), plan.variables(), plan.purpose());
    }

    CompletionStage<List<ReactiveResultSet>> insertBatch(InsertPlan.Template plan, List<List<Object>> rows) {
        checkCancelled();
        String sql = render(plan.sql(), plan.variablePositions(), rows.getFirst().size(), ExecutionPurpose.MUTATE);
        if (log != null) {
            log.batch(plan.sql(), plan.variablePositions(), rows);
        }
        return executor.selectBatch(connection, sql, rows).thenApply(results -> {
            checkCancelled();
            return results;
        });
    }

    CompletionStage<Object> insert(InsertPlan plan) {
        return insert(plan, (id, rows) -> id);
    }

    <R> CompletionStage<R> insert(InsertPlan plan, BiFunction<Object, ReactiveResultSet, R> finish) {
        return select(plan.sql(), plan.variablePositions(), plan.variables()).thenApply(result -> {
            var rows = result.rows();
            if (rows.size() != 1) {
                throw new ExecutionException("INSERT ... RETURNING must return exactly one ID");
            }
            return finish.apply(GeneratedIds.requireValue(plan.idProp(), rows.getFirst().get(0)), result);
        });
    }

    CompletionStage<ReactiveResultSet> select(String sql, List<Integer> positions, List<Object> variables) {
        return select(sql, positions, variables, ExecutionPurpose.MUTATE);
    }

    private CompletionStage<ReactiveResultSet> select(
            String sql, List<Integer> positions, List<Object> variables, ExecutionPurpose purpose) {
        return execute(sql, positions, variables, purpose, rendered -> executor.select(connection, rendered, variables));
    }

    CompletionStage<Object> insertReturningKey(
            String sql, List<Integer> positions, List<Object> variables, String column) {
        return execute(sql, positions, variables, ExecutionPurpose.MUTATE,
                rendered -> executor.insertReturningKey(connection, rendered, variables, column));
    }

    CompletionStage<Integer> update(String sql, List<Integer> positions, List<Object> variables) {
        return update(sql, positions, variables, ExecutionPurpose.MUTATE);
    }

    CompletionStage<Integer> update(
            String sql, List<Integer> positions, List<Object> variables, ExecutionPurpose purpose) {
        return execute(sql, positions, variables, purpose, rendered -> executor.update(connection, rendered, variables));
    }

    private <R> CompletionStage<R> execute(
            String sql, List<Integer> positions, List<Object> variables, ExecutionPurpose purpose,
            Function<String, CompletionStage<R>> work) {
        checkCancelled();
        String rendered = render(sql, positions, variables.size(), purpose);
        if (log != null) {
            log.statement(sql, positions, variables);
        }
        // Drain the driver's stage before release, but do not map cancelled results or schedule more SQL.
        return work.apply(rendered).thenApply(result -> {
            checkCancelled();
            return result;
        });
    }

    private String render(String sql, List<Integer> positions, int count, ExecutionPurpose purpose) {
        String rendered = connection.renderSql(sql, positions, count);
        if (translation != null) {
            translation.statement(rendered, purpose);
        }
        return rendered;
    }

    void checkCancelled() {
        if (cancelled.getAsBoolean()) {
            throw new CancellationException();
        }
    }
}
