package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.Input;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.mutation.GeneratedIds;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.impl.value.PropertyGetter;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

final class ReactiveSimpleEntitySaveCommandImpl<E> implements ReactiveSimpleEntitySaveCommand<E> {

    final QueryExecution execution;
    private final E entity;
    private final ReactiveSaveOptions options;

    ReactiveSimpleEntitySaveCommandImpl(QueryExecution execution, E entity, ReactiveSaveOptions options) {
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

    ReactiveSimpleEntitySaveCommand<E> withExecution(QueryExecution execution) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity, options);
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
    public ReactiveSimpleEntitySaveCommand<E> setTypeChangeAllowed(boolean allowed) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity, options.withTypeChangeAllowed(allowed));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setSaveReturningEnabled(boolean enabled) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity, options.withSaveReturningEnabled(enabled));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setSaveResultReadsAllProperties(boolean readsAllProperties) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity,
                options.withSaveResultReadsAllProperties(readsAllProperties));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> setConstraintViolationTranslatable(boolean enabled) {
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity,
                options.withConstraintViolationTranslatable(enabled));
    }

    @Override
    public ReactiveSimpleEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator) {
        if (translator == null)
            return this;
        return new ReactiveSimpleEntitySaveCommandImpl<>(execution, entity, options.withExceptionTranslator(translator));
    }

    @Override
    public CompletionStage<SimpleSaveResult<E>> execute() {
        return execute(null);
    }

    @Override
    public CompletionStage<SimpleSaveResult<E>> execute(@Nullable Fetcher<E> fetcher) {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            E input = SavePreProcessors.process(execution.client(), List.of(entity), options).getFirst();
            var plan = prepare(input, fetcher);
            return execution.onMutationConnection(existing, options.exceptionTranslator(), statements -> {
                plan.validate(statements);
                return plan.write().apply(statements);
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    record Prepared<E>(
            boolean transactionRequired, boolean requiresGeneratedKeys,
            Function<StatementExecution, CompletionStage<SimpleSaveResult<E>>> write) {
        void validate(StatementExecution statements) {
            statements.checkTransaction(transactionRequired);
            if (requiresGeneratedKeys)
                statements.checkGeneratedKeys();
        }
    }

    // Prepare each graph before borrowing. A batch or nested write reuses the caller's statement scope.
    Prepared<E> prepare(E input, @Nullable Fetcher<E> fetcher) {
        return prepare(input, fetcher, null);
    }

    Prepared<E> prepare(E input, @Nullable Fetcher<E> fetcher, @Nullable ImmutableProp backReference) {
        var projection = SaveResultFetch.of(execution, options, ((ImmutableSpi) entity).__type(), fetcher);
        var client = execution.client();
        var children = ChildSaves.prepare(execution, input, options);
        E root = children != null ? children.root() : input;
        var parent = options.parent((ImmutableSpi) root);
        var type = ((ImmutableSpi) root).__type();
        boolean trigger = client.hasTransactionListeners(type);
        boolean transaction = options.transactionRequired() || trigger ||
                parent != null && client.hasTransactionListeners(parent.getTargetType()) ||
                children != null && children.table().trigger();
        boolean loadOriginal = options.mode() != SaveMode.INSERT_ONLY && (trigger || client.getDraftInterceptor(type) != null);
        E prepared = options.mode() == SaveMode.INSERT_ONLY ? SaveInterceptors.inserts(client, List.of(root)).getFirst() : root;
        Function<StatementExecution, CompletionStage<SimpleSaveResult<E>>> write;
        if (loadOriginal) {
            transaction |= ScalarSaveSql.requiresLockedLookup(client, options.mode());
            write = null;
        } else if (parent != null || options.mode() == SaveMode.INSERT_ONLY && type.getVersionProp() == null &&
                !((ImmutableSpi) prepared).__isLoaded(type.getIdProp().getId())) {
            write = prepareInsert(prepared, parent, projection);
        } else {
            var scalar = ScalarSaves.prepare(client, prepared, options, projection);
            transaction |= scalar.needsTransaction();
            write = scalar::execute;
        }
        boolean needsKey = options.mode() != SaveMode.UPDATE_ONLY && GeneratedIds.requiresKey(client, (ImmutableSpi) prepared)
                || parent != null
                        && GeneratedIds.requiresKey(client, (ImmutableSpi) ((ImmutableSpi) root).__get(parent.getId()))
                || children != null && children.requiresGeneratedKeys();
        return new Prepared<>(transaction, needsKey, statements -> {
            if (write != null) {
                return save(statements, prepared, options.mode(), parent, children, projection, trigger, null, write);
            }
            return SaveInterceptors.prepare(client, statements, List.of(root), options, trigger).thenCompose(changes -> {
                var change = changes.getFirst();
                if (backReference != null) {
                    ChildSaves.checkBackReference((ImmutableSpi) change.entity(), backReference,
                            ((ImmutableSpi) root).__get(backReference.getId()));
                }
                var mode = change.writeMode(options.mode());
                var plan = ScalarSaves.prepare(client, change.entity(), options.withMode(mode), projection);
                return save(statements, change.entity(), mode, null, children, projection, trigger, change.original(),
                        st -> plan.executeIntercepted(st, change));
            });
        });
    }

    private CompletionStage<SimpleSaveResult<E>> save(
            StatementExecution statements, E root, SaveMode mode, @Nullable ImmutableProp parent,
            @Nullable ChildSaves<E> children, @Nullable SaveResultFetch<E> projection,
            boolean trigger, @Nullable ImmutableSpi original,
            Function<StatementExecution, CompletionStage<SimpleSaveResult<E>>> write) {
        var client = execution.client();
        // Only a single-table statement unambiguously identifies the offending entity.
        var diagnosticEntity = children == null && parent == null ? (ImmutableSpi) root : null;
        return SaveErrors.execute(statements, client, diagnosticEntity, mode, options.constraintViolationTranslatable(), () -> {
            var saved = client.getIdOnlyTargetCheckingLevel() == IdOnlyTargetCheckingLevel.NONE ? write.apply(statements)
                    : ReactiveIdOnlyTargetChecker.check(client, statements,
                            children == null ? (ImmutableSpi) root : children.withChildren(root))
                            .thenCompose(ignored -> write.apply(statements));
            if (trigger) {
                // Like MutationTrigger, capture the written columns before a Fetcher trims the result.
                saved = saved.thenApply(result -> {
                    if (result.getTotalAffectedRowCount() != 0) {
                        var row = ImmutableObjects.toLonely((ImmutableSpi) result.getModifiedEntity());
                        ReactiveMutationTrigger.fire(statements, client, original, row);
                    }
                    return result;
                });
            }
            if (children != null) {
                saved = saved.thenCompose(result -> children.finish(statements, result));
            }
            if (projection != null) {
                saved = saved.thenCompose(result -> projection.finish(statements, result));
            }
            return saved.thenApply(result -> result.getOriginalEntity() == entity ? result
                    : new SimpleSaveResult<>(result.getAffectedRowCountMap(), entity,
                            result.isAccepted() ? result.getModifiedEntity() : entity, result.isAccepted()));
        });
    }

    private Function<StatementExecution, CompletionStage<SimpleSaveResult<E>>> prepareInsert(
            E rootEntity, @Nullable ImmutableProp parent, @Nullable SaveResultFetch<E> projection) {
        var root = (ImmutableSpi) rootEntity;
        List<PropertyGetter> returning = projection != null ? projection.returning() : List.of();
        if (parent != null) {
            var plan = InsertPlan.prepare(execution.client(), root, parent, returning);
            var target = (ImmutableSpi) root.__get(parent.getId());
            var processed = SaveInterceptors.inserts(execution.client(), List.of(target)).getFirst();
            var first = InsertPlan.prepare(execution.client(), processed);
            return statements -> statements.insert(first).thenCompose(parentId -> {
                var client = execution.client();
                if (client.hasTransactionListeners(parent.getTargetType())) {
                    var inserted = InsertResult.finish(processed, parentId, null).getModifiedEntity();
                    ReactiveMutationTrigger.fire(statements, client, null, inserted);
                }
                return statements.insert(plan.withForeignKey(parentId),
                        (id, rows) -> InsertResult.finish(rootEntity, id,
                                new InsertResult.ParentId(parent, parentId, processed),
                                returning.isEmpty() ? null : projection.read(rootEntity, rows, returning)));
            });
        }
        var insert = InsertPlan.prepare(execution.client(), root, null, returning);
        return statements -> statements.insert(insert, (id, rows) -> InsertResult.finish(rootEntity, id, null,
                returning.isEmpty() ? null : projection.read(rootEntity, rows, returning)));
    }
}
