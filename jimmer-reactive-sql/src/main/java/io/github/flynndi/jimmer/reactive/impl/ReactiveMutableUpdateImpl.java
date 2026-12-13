package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveMutableUpdate;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.impl.ExpressionImplementor;
import org.babyfish.jimmer.sql.ast.impl.mutation.UpdatePlan;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ReactiveMutableUpdateImpl<T extends Table<?>> implements ReactiveMutableUpdate<T> {

    final QueryExecution execution;
    private final UpdatePlan<T> plan;

    ReactiveMutableUpdateImpl(QueryExecution execution, MutableRootQueryImpl<T> template) {
        this.execution = execution;
        this.plan = new UpdatePlan<>(template);
    }

    @Override
    public T getTable() {
        return plan.table();
    }

    @Override
    public <X> ReactiveMutableUpdate<T> set(PropExpression<X> path, @Nullable X value) {
        return set(path, value != null ? Expression.any().value(value) :
                Expression.nullValue(((ExpressionImplementor<X>) path).getType()));
    }

    @Override
    public <X> ReactiveMutableUpdate<T> set(PropExpression<X> path, Expression<X> value) {
        plan.set(path, value);
        return this;
    }

    @Override
    public ReactiveMutableUpdate<T> where(Predicate... predicates) {
        plan.where(predicates);
        return this;
    }

    @Override
    public CompletionStage<Integer> execute() {
        return execute(execution);
    }

    CompletionStage<Integer> execute(QueryExecution execution) {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            if (!plan.hasAssignments()) {
                return CompletableFuture.completedFuture(0);
            }
            var client = execution.client();
            if (client.hasTransactionListeners(plan.type())) {
                if (plan.updatesId()) {
                    throw new IllegalArgumentException("A transaction listener requires unchanged entity IDs");
                }
                var oldRows = plan.oldRows();
                return execution.onConnection(existing, statements ->
                        statements.mutateObserved(client, plan.type().getIdProp(),
                                scoped -> ReactiveMutationTrigger.execute(scoped, client, plan, oldRows)));
            }
            var sql = plan.render(null);
            return execution.onMutationConnection(existing, statements -> {
                statements.checkTransaction(client.isMutationTransactionRequired());
                return statements.update(sql.get_1(), sql.get_3(), sql.get_2(), ExecutionPurpose.UPDATE);
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }
}
