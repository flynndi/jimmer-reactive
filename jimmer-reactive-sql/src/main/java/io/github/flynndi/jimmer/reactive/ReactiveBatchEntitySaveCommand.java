package io.github.flynndi.jimmer.reactive;

import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;

import java.util.concurrent.CompletionStage;

/** Saves a batch of entities of one type on the same connection. */
public interface ReactiveBatchEntitySaveCommand<E> {

    ReactiveBatchEntitySaveCommand<E> setMode(SaveMode mode);

    ReactiveBatchEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode);

    ReactiveBatchEntitySaveCommand<E> setTransactionRequired(boolean required);

    /** Override the client setting for unique-constraint diagnostics and savepoint recovery. */
    ReactiveBatchEntitySaveCommand<E> setConstraintViolationTranslatable(boolean translatable);

    /** Override the client translator for this exception type on a derived command. */
    ReactiveBatchEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator);

    CompletionStage<BatchSaveResult<E>> execute();
}
