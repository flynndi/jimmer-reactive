package io.github.flynndi.jimmer.reactive.spring;

import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;

import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import reactor.core.publisher.Mono;

/** Each subscription executes the configured command with its immutable save options. */
public final class ReactorSimpleEntitySaveCommand<E> implements ReactorExecutable<SimpleSaveResult<E>> {

    private final ReactorJSqlClient owner;
    private final ReactiveSimpleEntitySaveCommand<E> delegate;

    ReactorSimpleEntitySaveCommand(ReactorJSqlClient owner, ReactiveSimpleEntitySaveCommand<E> delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public ReactorSimpleEntitySaveCommand<E> setMode(SaveMode mode) {
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.setMode(mode));
    }

    public ReactorSimpleEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode) {
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.setAssociatedModeAll(mode));
    }

    public ReactorSimpleEntitySaveCommand<E> setTransactionRequired(boolean required) {
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.setTransactionRequired(required));
    }

    public ReactorSimpleEntitySaveCommand<E> setTypeChangeAllowed() {
        return setTypeChangeAllowed(true);
    }

    public ReactorSimpleEntitySaveCommand<E> setTypeChangeAllowed(boolean allowed) {
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.setTypeChangeAllowed(allowed));
    }

    public ReactorSimpleEntitySaveCommand<E> setSaveReturningEnabled() {
        return setSaveReturningEnabled(true);
    }

    public ReactorSimpleEntitySaveCommand<E> setSaveReturningEnabled(boolean enabled) {
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.setSaveReturningEnabled(enabled));
    }

    public ReactorSimpleEntitySaveCommand<E> setSaveResultReadsAllProperties() {
        return setSaveResultReadsAllProperties(true);
    }

    public ReactorSimpleEntitySaveCommand<E> setSaveResultReadsAllProperties(boolean readsAllProperties) {
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.setSaveResultReadsAllProperties(readsAllProperties));
    }

    public ReactorSimpleEntitySaveCommand<E> setConstraintViolationTranslatable(boolean enabled) {
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.setConstraintViolationTranslatable(enabled));
    }

    public ReactorSimpleEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator) {
        if (translator == null)
            return this;
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.addExceptionTranslator(translator));
    }

    @Override
    public Mono<SimpleSaveResult<E>> execute() {
        return owner.submit(scope -> scope.bind(delegate).execute());
    }

    public Mono<SimpleSaveResult<E>> execute(Fetcher<E> fetcher) {
        return owner.submit(scope -> scope.bind(delegate).execute(fetcher));
    }
}
