package io.github.flynndi.jimmer.reactive.quarkus;

import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;

import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.smallrye.mutiny.Uni;

/** Immutable save options; each subscription executes the configured command. */
public final class MutinySimpleEntitySaveCommand<E> {

    private final ReactiveSimpleEntitySaveCommand<E> delegate;

    MutinySimpleEntitySaveCommand(ReactiveSimpleEntitySaveCommand<E> delegate) {
        this.delegate = delegate;
    }

    public MutinySimpleEntitySaveCommand<E> setMode(SaveMode mode) {
        return new MutinySimpleEntitySaveCommand<>(delegate.setMode(mode));
    }

    public MutinySimpleEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode) {
        return new MutinySimpleEntitySaveCommand<>(delegate.setAssociatedModeAll(mode));
    }

    public MutinySimpleEntitySaveCommand<E> setTransactionRequired(boolean required) {
        return new MutinySimpleEntitySaveCommand<>(delegate.setTransactionRequired(required));
    }

    public MutinySimpleEntitySaveCommand<E> setTypeChangeAllowed() {
        return setTypeChangeAllowed(true);
    }

    public MutinySimpleEntitySaveCommand<E> setTypeChangeAllowed(boolean allowed) {
        return new MutinySimpleEntitySaveCommand<>(delegate.setTypeChangeAllowed(allowed));
    }

    public MutinySimpleEntitySaveCommand<E> setSaveReturningEnabled() {
        return setSaveReturningEnabled(true);
    }

    public MutinySimpleEntitySaveCommand<E> setSaveReturningEnabled(boolean enabled) {
        return new MutinySimpleEntitySaveCommand<>(delegate.setSaveReturningEnabled(enabled));
    }

    public MutinySimpleEntitySaveCommand<E> setSaveResultReadsAllProperties() {
        return setSaveResultReadsAllProperties(true);
    }

    public MutinySimpleEntitySaveCommand<E> setSaveResultReadsAllProperties(boolean readsAllProperties) {
        return new MutinySimpleEntitySaveCommand<>(delegate.setSaveResultReadsAllProperties(readsAllProperties));
    }

    public MutinySimpleEntitySaveCommand<E> setConstraintViolationTranslatable(boolean enabled) {
        return new MutinySimpleEntitySaveCommand<>(delegate.setConstraintViolationTranslatable(enabled));
    }

    public MutinySimpleEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator) {
        if (translator == null)
            return this;
        return new MutinySimpleEntitySaveCommand<>(delegate.addExceptionTranslator(translator));
    }

    public Uni<SimpleSaveResult<E>> execute() {
        return Uni.createFrom().completionStage(delegate::execute);
    }

    public Uni<SimpleSaveResult<E>> execute(Fetcher<E> fetcher) {
        return Uni.createFrom().completionStage(() -> delegate.execute(fetcher));
    }
}
