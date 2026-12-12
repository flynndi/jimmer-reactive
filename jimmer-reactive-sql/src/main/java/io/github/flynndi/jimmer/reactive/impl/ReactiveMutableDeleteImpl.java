package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveMutableDelete;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.impl.mutation.MutationQuerySupport;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Freeze the predicate template and share the execution path with entity deletion. */
final class ReactiveMutableDeleteImpl<T extends TableProxy<?>> implements ReactiveMutableDelete<T> {

    private final QueryExecution execution;
    private final MutableRootQueryImpl<T> template;
    private DeleteMode mode = DeleteMode.AUTO;

    ReactiveMutableDeleteImpl(QueryExecution execution, T table) {
        this.execution = execution;
        template = MutationQuerySupport.query(execution.client(), table, ExecutionPurpose.delete(QueryReason.NONE));
    }

    @Override
    public T getTable() {
        return template.getTable();
    }

    @Override
    public ReactiveMutableDelete<T> where(Predicate... predicates) {
        template.where(predicates);
        return this;
    }

    @Override
    public ReactiveMutableDelete<T> setMode(DeleteMode mode) {
        template.validateMutable();
        this.mode = Objects.requireNonNull(mode, "mode");
        return this;
    }

    @Override
    public CompletionStage<Integer> execute() {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            var query = MutationQuerySupport.executionQuery(template);
            var client = execution.client();
            var deleteMode = mode;
            return execution.onConnection(existing, statements -> {
                statements.checkTransaction(client.isMutationTransactionRequired());
                return new ReactiveDeleter(client, statements, deleteMode, Map.of())
                        .execute(query)
                        .thenApply(DeleteResult::getTotalAffectedRowCount);
            });
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }
}
