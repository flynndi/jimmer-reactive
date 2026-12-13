package io.github.flynndi.jimmer.reactive;

import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;

import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

/** Immutable configuration for one save. Defaults to UPSERT and REPLACE. */
public interface ReactiveSimpleEntitySaveCommand<E> {

    ReactiveSimpleEntitySaveCommand<E> setMode(SaveMode mode);

    /** A new many-to-one target requires APPEND. An ID-only reference is never inserted. */
    ReactiveSimpleEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode);

    /** Overrides the client check. Disabling it still participates in the caller's transaction. */
    ReactiveSimpleEntitySaveCommand<E> setTransactionRequired(boolean required);

    default ReactiveSimpleEntitySaveCommand<E> setTypeChangeAllowed() {
        return setTypeChangeAllowed(true);
    }

    /** Override the client default for a concrete single-table entity with an existing ID. */
    ReactiveSimpleEntitySaveCommand<E> setTypeChangeAllowed(boolean allowed);

    default ReactiveSimpleEntitySaveCommand<E> setSaveReturningEnabled() {
        return setSaveReturningEnabled(true);
    }

    ReactiveSimpleEntitySaveCommand<E> setSaveReturningEnabled(boolean enabled);

    default ReactiveSimpleEntitySaveCommand<E> setSaveResultReadsAllProperties() {
        return setSaveResultReadsAllProperties(true);
    }

    ReactiveSimpleEntitySaveCommand<E> setSaveResultReadsAllProperties(boolean readsAllProperties);

    /** Override the client setting for unique-constraint diagnostics and savepoint recovery. */
    ReactiveSimpleEntitySaveCommand<E> setConstraintViolationTranslatable(boolean enabled);

    /** Override the client translator for this exception type on a derived command. */
    ReactiveSimpleEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator);

    CompletionStage<SimpleSaveResult<E>> execute();

    CompletionStage<SimpleSaveResult<E>> execute(Fetcher<E> fetcher);
}
