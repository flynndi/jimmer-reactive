package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;

import java.util.concurrent.CompletionStage;

/** Immutable configuration for one save. Set INSERT_ONLY explicitly before execution. */
public interface ReactiveSimpleEntitySaveCommand<E> {

    ReactiveSimpleEntitySaveCommand<E> setMode(SaveMode mode);

    /** A new many-to-one target requires APPEND. An ID-only reference is never inserted. */
    ReactiveSimpleEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode);

    /** Overrides the client check. Disabling it still participates in the caller's transaction. */
    ReactiveSimpleEntitySaveCommand<E> setTransactionRequired(boolean required);

    CompletionStage<SimpleSaveResult<E>> execute();
}
