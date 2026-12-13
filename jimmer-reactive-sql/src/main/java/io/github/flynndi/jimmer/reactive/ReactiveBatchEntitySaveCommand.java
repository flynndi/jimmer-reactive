package io.github.flynndi.jimmer.reactive;

import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.fetcher.Fetcher;

import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

/** Saves a batch of entities of one type on the same connection. */
public interface ReactiveBatchEntitySaveCommand<E> {

    ReactiveBatchEntitySaveCommand<E> setMode(SaveMode mode);

    ReactiveBatchEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode);

    ReactiveBatchEntitySaveCommand<E> setTransactionRequired(boolean required);

    default ReactiveBatchEntitySaveCommand<E> setTypeChangeAllowed() {
        return setTypeChangeAllowed(true);
    }

    /** Override the client default for a concrete single-table entity with an existing ID. */
    ReactiveBatchEntitySaveCommand<E> setTypeChangeAllowed(boolean allowed);

    default ReactiveBatchEntitySaveCommand<E> setSaveReturningEnabled() {
        return setSaveReturningEnabled(true);
    }

    ReactiveBatchEntitySaveCommand<E> setSaveReturningEnabled(boolean enabled);

    default ReactiveBatchEntitySaveCommand<E> setSaveResultReadsAllProperties() {
        return setSaveResultReadsAllProperties(true);
    }

    ReactiveBatchEntitySaveCommand<E> setSaveResultReadsAllProperties(boolean readsAllProperties);

    /** Override the client setting for unique-constraint diagnostics and savepoint recovery. */
    ReactiveBatchEntitySaveCommand<E> setConstraintViolationTranslatable(boolean translatable);

    /** Override the client translator for this exception type on a derived command. */
    ReactiveBatchEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator);

    CompletionStage<BatchSaveResult<E>> execute();

    CompletionStage<BatchSaveResult<E>> execute(Fetcher<E> fetcher);
}
