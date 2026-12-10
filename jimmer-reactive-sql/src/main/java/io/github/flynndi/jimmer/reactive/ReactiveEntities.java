package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletionStage;

/** Entity operations within the connection scope of the owning reactive client. */
public interface ReactiveEntities {

    /** Finds an entity or generated View by ID. Missing or filtered rows return null. */
    <E> CompletionStage<@Nullable E> findById(Class<E> type, Object id);

    <E> CompletionStage<@Nullable E> findById(Fetcher<E> fetcher, Object id);

    /** Ignores null and duplicate IDs. Results follow query order and omit missing entities. */
    <E> CompletionStage<List<E>> findByIds(Class<E> type, Iterable<?> ids);

    <E> CompletionStage<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids);

    <E> ReactiveSimpleEntitySaveCommand<E> saveCommand(E entity);

    <E> ReactiveBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities);

    default <E> CompletionStage<BatchSaveResult<E>> saveEntities(Iterable<E> entities, SaveMode mode, AssociatedSaveMode associatedMode) {
        return saveEntitiesCommand(entities).setMode(mode).setAssociatedModeAll(associatedMode).execute();
    }

    /** Use the command defaults (UPSERT and REPLACE) on the owning client's connection. */
    default <E> CompletionStage<SimpleSaveResult<E>> save(E entity) {
        return saveCommand(entity).execute();
    }

    /** For atomic cascades supply an active transaction. */
    default <E> CompletionStage<SimpleSaveResult<E>> save(E entity, SaveMode mode, AssociatedSaveMode associatedMode) {
        return saveCommand(entity).setMode(mode).setAssociatedModeAll(associatedMode).execute();
    }
}
