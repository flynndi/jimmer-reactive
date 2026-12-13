package io.github.flynndi.jimmer.reactive.spring;

import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.fetcher.Fetcher;

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import reactor.core.publisher.Mono;

/** Each subscription executes the configured command with its immutable save options. */
public final class ReactorBatchEntitySaveCommand<E> implements ReactorExecutable<BatchSaveResult<E>> {

    private final ReactorJSqlClient owner;
    private final ReactiveBatchEntitySaveCommand<E> delegate;

    ReactorBatchEntitySaveCommand(ReactorJSqlClient owner, ReactiveBatchEntitySaveCommand<E> delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public ReactorBatchEntitySaveCommand<E> setMode(SaveMode mode) {
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.setMode(mode));
    }

    public ReactorBatchEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode) {
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.setAssociatedModeAll(mode));
    }

    public ReactorBatchEntitySaveCommand<E> setTransactionRequired(boolean required) {
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.setTransactionRequired(required));
    }

    public ReactorBatchEntitySaveCommand<E> setTypeChangeAllowed() {
        return setTypeChangeAllowed(true);
    }

    public ReactorBatchEntitySaveCommand<E> setTypeChangeAllowed(boolean allowed) {
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.setTypeChangeAllowed(allowed));
    }

    public ReactorBatchEntitySaveCommand<E> setSaveReturningEnabled() {
        return setSaveReturningEnabled(true);
    }

    public ReactorBatchEntitySaveCommand<E> setSaveReturningEnabled(boolean enabled) {
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.setSaveReturningEnabled(enabled));
    }

    public ReactorBatchEntitySaveCommand<E> setSaveResultReadsAllProperties() {
        return setSaveResultReadsAllProperties(true);
    }

    public ReactorBatchEntitySaveCommand<E> setSaveResultReadsAllProperties(boolean readsAllProperties) {
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.setSaveResultReadsAllProperties(readsAllProperties));
    }

    public ReactorBatchEntitySaveCommand<E> setConstraintViolationTranslatable(boolean enabled) {
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.setConstraintViolationTranslatable(enabled));
    }

    public ReactorBatchEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator) {
        if (translator == null)
            return this;
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.addExceptionTranslator(translator));
    }

    @Override
    public Mono<BatchSaveResult<E>> execute() {
        return owner.submit(scope -> scope.bind(delegate).execute());
    }

    public Mono<BatchSaveResult<E>> execute(Fetcher<E> fetcher) {
        return owner.submit(scope -> scope.bind(delegate).execute(fetcher));
    }
}
