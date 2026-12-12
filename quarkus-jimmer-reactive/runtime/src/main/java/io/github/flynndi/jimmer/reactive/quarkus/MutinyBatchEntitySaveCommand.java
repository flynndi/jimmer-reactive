package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.smallrye.mutiny.Uni;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;

/** Immutable save options; each subscription executes the configured command. */
public final class MutinyBatchEntitySaveCommand<E> {

    private final ReactiveBatchEntitySaveCommand<E> delegate;

    MutinyBatchEntitySaveCommand(ReactiveBatchEntitySaveCommand<E> delegate) {
        this.delegate = delegate;
    }

    public MutinyBatchEntitySaveCommand<E> setMode(SaveMode mode) {
        return new MutinyBatchEntitySaveCommand<>(delegate.setMode(mode));
    }

    public MutinyBatchEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode) {
        return new MutinyBatchEntitySaveCommand<>(delegate.setAssociatedModeAll(mode));
    }

    public MutinyBatchEntitySaveCommand<E> setTransactionRequired(boolean required) {
        return new MutinyBatchEntitySaveCommand<>(delegate.setTransactionRequired(required));
    }

    public MutinyBatchEntitySaveCommand<E> setConstraintViolationTranslatable(boolean enabled) {
        return new MutinyBatchEntitySaveCommand<>(delegate.setConstraintViolationTranslatable(enabled));
    }

    public MutinyBatchEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator) {
        if (translator == null) return this;
        return new MutinyBatchEntitySaveCommand<>(delegate.addExceptionTranslator(translator));
    }

    public Uni<BatchSaveResult<E>> execute() {
        return Uni.createFrom().completionStage(delegate::execute);
    }
}
