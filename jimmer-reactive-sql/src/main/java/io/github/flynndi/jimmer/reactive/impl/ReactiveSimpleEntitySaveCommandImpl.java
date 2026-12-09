package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import org.babyfish.jimmer.Input;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ReactiveSimpleEntitySaveCommandImpl<E> implements ReactiveSimpleEntitySaveCommand<E> {

    private final QueryExecution execution;
    private final E entity;
    private final InsertOptions options;

    private ReactiveSimpleEntitySaveCommandImpl(QueryExecution execution, E entity, InsertOptions options) {
        this.execution = execution;
        this.entity = entity;
        this.options = options;
    }

    static <E> ReactiveSimpleEntitySaveCommand<E> of(QueryExecution execution, E entity) {
        if (entity instanceof Iterable<?> || entity instanceof Input<?>) {
            throw new IllegalArgumentException("saveCommand expects a single entity");
        }
        if (!(entity instanceof ImmutableSpi spi) || !spi.__type().isEntity() || entity instanceof DraftSpi) {
            throw new IllegalArgumentException("saveCommand expects an immutable entity");
        }
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity,
                new InsertOptions(SaveMode.UPSERT, AssociatedSaveMode.REPLACE, execution.client().isMutationTransactionRequired()));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setMode(SaveMode mode) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity,
                new InsertOptions(Objects.requireNonNull(mode), options.associatedMode(), options.transactionRequired()));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity,
                new InsertOptions(options.mode(), Objects.requireNonNull(mode), options.transactionRequired()));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setTransactionRequired(boolean required) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity,
                new InsertOptions(options.mode(), options.associatedMode(), required));
    }

    @Override
    public CompletionStage<SimpleSaveResult<E>> execute() {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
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
