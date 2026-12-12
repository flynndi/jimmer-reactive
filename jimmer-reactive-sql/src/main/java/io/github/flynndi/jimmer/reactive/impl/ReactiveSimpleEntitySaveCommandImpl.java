package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import org.babyfish.jimmer.Input;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class ReactiveSimpleEntitySaveCommandImpl<E> implements ReactiveSimpleEntitySaveCommand<E> {

    private final QueryExecution execution;
    private final E entity;
    private final ReactiveSaveOptions options;

    private ReactiveSimpleEntitySaveCommandImpl(QueryExecution execution, E entity, ReactiveSaveOptions options) {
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
                ReactiveSaveOptions.defaults(execution.client()));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setMode(SaveMode mode) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity, options.withMode(mode));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity, options.withAssociatedMode(mode));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setTransactionRequired(boolean required) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity, options.withTransactionRequired(required));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setConstraintViolationTranslatable(boolean enabled) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity, options.withConstraintViolationTranslatable(enabled));
    }

    @Override
    public CompletionStage<SimpleSaveResult<E>> execute() {
        return execute(null);
    }

    @Override
    public CompletionStage<SimpleSaveResult<E>> execute(@Nullable Fetcher<E> fetcher) {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            if (fetcher != null && fetcher.getImmutableType() != ((ImmutableSpi) entity).__type()) {
                throw new IllegalArgumentException("The save Fetcher must match the entity type");
            }
            var projection = fetcher != null ? new SaveResultFetch<>(execution, fetcher, options.associatedMode()) : null;
            var children = ChildSaves.prepare(execution.client(), entity, options);
            E root = children != null ? children.root() : entity;
            var parent = options.parent((ImmutableSpi) root);
            var client = execution.client();
            ReactiveSaveOptions.validateEntityListeners(client, ((ImmutableSpi) root).__type());
            if (parent != null) {
                ReactiveSaveOptions.validateEntityListeners(client, parent.getTargetType());
            }
            var write = prepareRoot(root, parent);
            // Only a single-table statement unambiguously identifies the offending entity.
            var diagnosticEntity = children == null && parent == null ? (ImmutableSpi) root : null;
            return execution.onMutationConnection(existing, statements -> {
                statements.checkTransaction(options.transactionRequired());
                return SaveErrors.execute(statements, execution.client(), diagnosticEntity, options.mode(),
                        options.constraintViolationTranslatable(), () -> {
                            var saved = client.getIdOnlyTargetCheckingLevel() == IdOnlyTargetCheckingLevel.NONE ?
                                    write.apply(statements) :
                                    ReactiveIdOnlyTargetChecker.check(client, statements, (ImmutableSpi) entity)
                                            .thenCompose(ignored -> write.apply(statements));
                            if (children != null) {
                                saved = saved.thenCompose(result -> children.finish(statements, result));
                            }
                            return projection == null ? saved : saved.thenCompose(result -> projection.finish(statements, result));
                        });
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private Function<StatementExecution, CompletionStage<SimpleSaveResult<E>>> prepareRoot(E rootEntity, @Nullable ImmutableProp parent) {
        var root = (ImmutableSpi) rootEntity;
        if (parent != null) {
            var plan = InsertPlan.prepare(execution.client(), root, parent);
            var first = InsertPlan.prepare(execution.client(), (ImmutableSpi) root.__get(parent.getId()));
            return statements -> statements.insert(first).thenCompose(parentId ->
                    statements.insert(plan.withForeignKey(parentId)).thenApply(id ->
                            InsertResult.finish(rootEntity, id, new InsertResult.ParentId(parent, parentId))));
        }
        if (options.mode() == SaveMode.INSERT_ONLY && root.__type().getVersionProp() == null &&
                !root.__isLoaded(root.__type().getIdProp().getId())) {
            var insert = InsertPlan.prepare(execution.client(), root);
            return statements -> statements.insert(insert).thenApply(id -> InsertResult.finish(rootEntity, id, null));
        }
        return ScalarSaves.prepare(execution.client(), rootEntity, options.mode())::execute;
    }
}
