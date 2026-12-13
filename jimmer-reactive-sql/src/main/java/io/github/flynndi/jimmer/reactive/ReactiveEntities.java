package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.View;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.ast.query.Example;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.jspecify.annotations.Nullable;

/**
 * Entity operations in the owning client's connection scope.
 * ID lookups apply user filters. ID deletions require IDs already authorized by the caller.
 */
public interface ReactiveEntities {

    /** Lock rows selected by ID in the caller's transaction. Leaves the original accessor unchanged. */
    ReactiveEntities forUpdate();

    /** Finds an entity or generated View by ID. Missing or filtered rows return null. */
    <E> CompletionStage<@Nullable E> findById(Class<E> type, Object id);

    <E> CompletionStage<@Nullable E> findById(Fetcher<E> fetcher, Object id);

    /** Fails with EmptyResultException if no visible row has this ID. */
    <E> CompletionStage<E> findOneById(Class<E> type, Object id);

    <E> CompletionStage<E> findOneById(Fetcher<E> fetcher, Object id);

    /** Ignores null and duplicate IDs. Results follow query order and omit missing entities. */
    <E> CompletionStage<List<E>> findByIds(Class<E> type, Iterable<?> ids);

    <E> CompletionStage<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids);

    /** Index visible results by their entity IDs in query order. The View must expose its ID. */
    <ID, E> CompletionStage<Map<ID, E>> findMapByIds(Class<E> type, Iterable<ID> ids);

    <ID, E> CompletionStage<Map<ID, E>> findMapByIds(Fetcher<E> fetcher, Iterable<ID> ids);

    <E> CompletionStage<List<E>> findAll(Class<E> type);

    <E> CompletionStage<List<E>> findAll(Class<E> type, TypedProp.Scalar<?, ?>... sortedProps);

    <E> CompletionStage<List<E>> findAll(Fetcher<E> fetcher, TypedProp.Scalar<?, ?>... sortedProps);

    <E> CompletionStage<List<E>> findByExample(Example<E> example, TypedProp.Scalar<?, ?>... sortedProps);

    <E> CompletionStage<List<E>> findByExample(
            Example<E> example, Fetcher<E> fetcher, TypedProp.Scalar<?, ?>... sortedProps);

    <E, V extends View<E>> CompletionStage<List<V>> findExample(
            Class<V> viewType, Example<E> example, TypedProp.Scalar<?, ?>... sortedProps);

    <E> ReactiveSimpleEntitySaveCommand<E> saveCommand(E entity);

    <E> ReactiveBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities);

    default <E> CompletionStage<BatchSaveResult<E>> saveEntities(Iterable<E> entities, SaveMode mode,
            AssociatedSaveMode associatedMode) {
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

    default CompletionStage<DeleteResult> delete(Class<?> type, Object id) {
        return deleteCommand(type, id).execute();
    }

    default CompletionStage<DeleteResult> delete(Class<?> type, Object id, DeleteMode mode) {
        return deleteCommand(type, id).setMode(mode).execute();
    }

    /** Accepts an entity or generated View type and the underlying entity ID. */
    ReactiveDeleteCommand deleteCommand(Class<?> type, Object id);

    default ReactiveDeleteCommand deleteCommand(Class<?> type, Object id, DeleteMode mode) {
        return deleteCommand(type, id).setMode(mode);
    }

    default CompletionStage<DeleteResult> deleteAll(Class<?> type, Iterable<?> ids) {
        return deleteAllCommand(type, ids).execute();
    }

    default CompletionStage<DeleteResult> deleteAll(Class<?> type, Iterable<?> ids, DeleteMode mode) {
        return deleteAllCommand(type, ids).setMode(mode).execute();
    }

    /** Snapshots distinct IDs once. Empty commands return zero counts without borrowing a connection. */
    ReactiveDeleteCommand deleteAllCommand(Class<?> type, Iterable<?> ids);
}
