package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveEntities;
import io.smallrye.mutiny.Uni;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.jspecify.annotations.Nullable;

import java.util.List;

/** Entity operations on the owning client's connection scope. */
public final class MutinyEntities {

    private final ReactiveEntities delegate;

    MutinyEntities(ReactiveEntities delegate) {
        this.delegate = delegate;
    }

    public <E> Uni<@Nullable E> findById(Class<E> type, Object id) {
        return Uni.createFrom().completionStage(() -> delegate.findById(type, id));
    }

    public <E> Uni<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return Uni.createFrom().completionStage(() -> delegate.findById(fetcher, id));
    }

    public <E> Uni<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return Uni.createFrom().completionStage(() -> delegate.findByIds(type, ids));
    }

    public <E> Uni<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return Uni.createFrom().completionStage(() -> delegate.findByIds(fetcher, ids));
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
}
