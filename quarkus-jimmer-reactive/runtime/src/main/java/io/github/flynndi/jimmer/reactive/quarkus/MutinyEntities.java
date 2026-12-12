package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveEntities;
import io.smallrye.mutiny.Uni;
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

import java.util.List;
import java.util.Map;

/**
 * Entity operations in the owning client's connection scope.
 * ID lookups apply user filters. ID deletions require IDs already authorized by the caller.
 */
public final class MutinyEntities {

    private final ReactiveEntities delegate;

    MutinyEntities(ReactiveEntities delegate) {
        this.delegate = delegate;
    }

    public MutinyEntities forUpdate() {
        var locked = delegate.forUpdate();
        return locked == delegate ? this : new MutinyEntities(locked);
    }

    public <E> Uni<@Nullable E> findById(Class<E> type, Object id) {
        return Uni.createFrom().completionStage(() -> delegate.findById(type, id));
    }

    public <E> Uni<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return Uni.createFrom().completionStage(() -> delegate.findById(fetcher, id));
    }

    public <E> Uni<E> findOneById(Class<E> type, Object id) {
        return Uni.createFrom().completionStage(() -> delegate.findOneById(type, id));
    }

    public <E> Uni<E> findOneById(Fetcher<E> fetcher, Object id) {
        return Uni.createFrom().completionStage(() -> delegate.findOneById(fetcher, id));
    }

    public <E> Uni<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return Uni.createFrom().completionStage(() -> delegate.findByIds(type, ids));
    }

    public <E> Uni<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return Uni.createFrom().completionStage(() -> delegate.findByIds(fetcher, ids));
    }

    public <ID, E> Uni<Map<ID, E>> findMapByIds(Class<E> type, Iterable<ID> ids) {
        return Uni.createFrom().completionStage(() -> delegate.findMapByIds(type, ids));
    }

    public <ID, E> Uni<Map<ID, E>> findMapByIds(Fetcher<E> fetcher, Iterable<ID> ids) {
        return Uni.createFrom().completionStage(() -> delegate.findMapByIds(fetcher, ids));
    }

    public <E> Uni<List<E>> findAll(Class<E> type) {
        return Uni.createFrom().completionStage(() -> delegate.findAll(type));
    }

    public <E> Uni<List<E>> findAll(Class<E> type, TypedProp.Scalar<?, ?>... sortedProps) {
        return Uni.createFrom().completionStage(() -> delegate.findAll(type, sortedProps));
    }

    public <E> Uni<List<E>> findAll(Fetcher<E> fetcher, TypedProp.Scalar<?, ?>... sortedProps) {
        return Uni.createFrom().completionStage(() -> delegate.findAll(fetcher, sortedProps));
    }

    public <E> Uni<List<E>> findByExample(Example<E> example, TypedProp.Scalar<?, ?>... sortedProps) {
        return Uni.createFrom().completionStage(() -> delegate.findByExample(example, sortedProps));
    }

    public <E> Uni<List<E>> findByExample(
            Example<E> example, Fetcher<E> fetcher, TypedProp.Scalar<?, ?>... sortedProps
    ) {
        return Uni.createFrom().completionStage(() -> delegate.findByExample(example, fetcher, sortedProps));
    }

    public <E, V extends View<E>> Uni<List<V>> findExample(
            Class<V> viewType, Example<E> example, TypedProp.Scalar<?, ?>... sortedProps
    ) {
        return Uni.createFrom().completionStage(() -> delegate.findExample(viewType, example, sortedProps));
    }

    public <E> MutinySimpleEntitySaveCommand<E> saveCommand(E entity) {
        return new MutinySimpleEntitySaveCommand<>(delegate.saveCommand(entity));
    }

    public <E> MutinyBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities) {
        return new MutinyBatchEntitySaveCommand<>(delegate.saveEntitiesCommand(entities));
    }

    public <E> Uni<BatchSaveResult<E>> saveEntities(Iterable<E> entities, SaveMode mode, AssociatedSaveMode associatedMode) {
        return Uni.createFrom().completionStage(() -> delegate.saveEntities(entities, mode, associatedMode));
    }

    public <E> Uni<SimpleSaveResult<E>> save(E entity) {
        return Uni.createFrom().completionStage(() -> delegate.save(entity));
    }

    public <E> Uni<SimpleSaveResult<E>> save(E entity, SaveMode mode, AssociatedSaveMode associatedMode) {
        return Uni.createFrom().completionStage(() -> delegate.save(entity, mode, associatedMode));
    }

    public Uni<DeleteResult> delete(Class<?> type, Object id) {
        return Uni.createFrom().completionStage(() -> delegate.delete(type, id));
    }

    public Uni<DeleteResult> delete(Class<?> type, Object id, DeleteMode mode) {
        return Uni.createFrom().completionStage(() -> delegate.delete(type, id, mode));
    }

    public MutinyDeleteCommand deleteCommand(Class<?> type, Object id) {
        return new MutinyDeleteCommand(delegate.deleteCommand(type, id));
    }

    public MutinyDeleteCommand deleteCommand(Class<?> type, Object id, DeleteMode mode) {
        return new MutinyDeleteCommand(delegate.deleteCommand(type, id, mode));
    }

    public Uni<DeleteResult> deleteAll(Class<?> type, Iterable<?> ids) {
        return Uni.createFrom().completionStage(() -> delegate.deleteAll(type, ids));
    }

    public Uni<DeleteResult> deleteAll(Class<?> type, Iterable<?> ids, DeleteMode mode) {
        return Uni.createFrom().completionStage(() -> delegate.deleteAll(type, ids, mode));
    }

    public MutinyDeleteCommand deleteAllCommand(Class<?> type, Iterable<?> ids) {
        return new MutinyDeleteCommand(delegate.deleteAllCommand(type, ids));
    }
}
