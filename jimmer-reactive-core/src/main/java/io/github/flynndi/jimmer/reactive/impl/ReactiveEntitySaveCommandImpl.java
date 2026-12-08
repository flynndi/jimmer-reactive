package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveEntitySaveCommand;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertOptions;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleEntitySaveCommand;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ReactiveEntitySaveCommandImpl<E> implements ReactiveEntitySaveCommand<E> {

    private final QueryExecution execution;
    private final E entity;
    private final SimpleEntitySaveCommand<E> command;

    ReactiveEntitySaveCommandImpl(QueryExecution execution, E entity, SimpleEntitySaveCommand<E> command) {
        this.execution = execution;
        this.entity = entity;
        this.command = command;
    }

    @Override
    public ReactiveEntitySaveCommand<E> setMode(SaveMode mode) {
        return new ReactiveEntitySaveCommandImpl<>(execution, entity, command.setMode(Objects.requireNonNull(mode)));
    }

    @Override
    public ReactiveEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode) {
        return new ReactiveEntitySaveCommandImpl<>(
                execution, entity, command.setAssociatedModeAll(Objects.requireNonNull(mode))
        );
    }

    @Override
    public ReactiveEntitySaveCommand<E> setTransactionRequired(boolean required) {
        return new ReactiveEntitySaveCommandImpl<>(execution, entity, command.setTransactionRequired(required));
    }

    @Override
    public CompletionStage<SimpleSaveResult<E>> execute() {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            var options = InsertOptions.resolve(command);
            var root = (ImmutableSpi) entity;
            var parent = options.parent(root);
            // Validate both shapes before borrowing. The only value left to bind is the generated FK.
            var plan = InsertPlan.prepare(execution.client(), root, parent);
            var first = parent == null ? null :
                    InsertPlan.prepare(execution.client(), (ImmutableSpi) root.__get(parent.getId()));
            return execution.onConnection(existing, statements -> {
                statements.checkTransaction(options.transactionRequired());
                if (first == null) {
                    return statements.insert(plan).thenApply(id -> InsertResult.finish(entity, id, null));
                }
                return statements.insert(first).thenCompose(parentId ->
                        statements.insert(plan.withForeignKey(parentId))
                                .thenApply(id -> InsertResult.finish(entity, id, new InsertResult.ParentId(parent, parentId)))
                );
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }
}
