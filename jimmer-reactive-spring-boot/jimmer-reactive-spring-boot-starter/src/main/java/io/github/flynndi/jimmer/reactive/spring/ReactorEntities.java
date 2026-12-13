package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.ReactiveEntities;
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
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.stream.StreamSupport;

/**
 * Entity operations in the owning client's connection scope.
 * ID lookups apply user filters. ID deletions require IDs already authorized by the caller.
 */
public final class ReactorEntities {

    private final ReactorJSqlClient owner;
    private final ReactiveEntities delegate;

    ReactorEntities(ReactorJSqlClient owner, ReactiveEntities delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public ReactorEntities forUpdate() {
        var locked = delegate.forUpdate();
        return locked == delegate ? this : new ReactorEntities(owner, locked);
    }

    public <E> Mono<E> findById(Class<E> type, Object id) {
        return owner.submit(scope -> scope.bind(delegate).findById(type, id));
    }

    public <E> Mono<E> findById(Fetcher<E> fetcher, Object id) {
        return owner.submit(scope -> scope.bind(delegate).findById(fetcher, id));
    }

    public <E> Mono<E> findOneById(Class<E> type, Object id) {
        return owner.submit(scope -> scope.bind(delegate).findOneById(type, id));
    }

    public <E> Mono<E> findOneById(Fetcher<E> fetcher, Object id) {
        return owner.submit(scope -> scope.bind(delegate).findOneById(fetcher, id));
    }

    public <E> Mono<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        var input = snapshot(ids);
        return owner.submit(scope -> scope.bind(delegate).findByIds(type, input));
    }

    public <E> Mono<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        var input = snapshot(ids);
        return owner.submit(scope -> scope.bind(delegate).findByIds(fetcher, input));
    }

    public <ID, E> Mono<Map<ID, E>> findMapByIds(Class<E> type, Iterable<ID> ids) {
        var input = snapshot(ids);
        return owner.submit(scope -> scope.bind(delegate).findMapByIds(type, input));
    }

    public <ID, E> Mono<Map<ID, E>> findMapByIds(Fetcher<E> fetcher, Iterable<ID> ids) {
        var input = snapshot(ids);
        return owner.submit(scope -> scope.bind(delegate).findMapByIds(fetcher, input));
    }

    // An Iterable can be single-pass. As in the core ID loader, ignore null input and allow null entries.
    private static <ID> List<ID> snapshot(Iterable<ID> ids) {
        return ids == null ? List.of() : StreamSupport.stream(ids.spliterator(), false).toList();
    }

    public <E> Mono<List<E>> findAll(Class<E> type) {
        return owner.submit(scope -> scope.bind(delegate).findAll(type));
    }

    public <E> Mono<List<E>> findAll(Class<E> type, TypedProp.Scalar<?, ?>... sortedProps) {
        return owner.submit(scope -> scope.bind(delegate).findAll(type, sortedProps));
    }

    public <E> Mono<List<E>> findAll(Fetcher<E> fetcher, TypedProp.Scalar<?, ?>... sortedProps) {
        return owner.submit(scope -> scope.bind(delegate).findAll(fetcher, sortedProps));
    }

    public <E> Mono<List<E>> findByExample(Example<E> example, TypedProp.Scalar<?, ?>... sortedProps) {
        return owner.submit(scope -> scope.bind(delegate).findByExample(example, sortedProps));
    }

    public <E> Mono<List<E>> findByExample(
            Example<E> example, Fetcher<E> fetcher, TypedProp.Scalar<?, ?>... sortedProps
    ) {
        return owner.submit(scope -> scope.bind(delegate).findByExample(example, fetcher, sortedProps));
    }

    public <E, V extends View<E>> Mono<List<V>> findExample(
            Class<V> viewType, Example<E> example, TypedProp.Scalar<?, ?>... sortedProps
    ) {
        return owner.submit(scope -> scope.bind(delegate).findExample(viewType, example, sortedProps));
    }

    public <E> ReactorSimpleEntitySaveCommand<E> saveCommand(E entity) {
        return new ReactorSimpleEntitySaveCommand<>(owner, delegate.saveCommand(entity));
    }

    public <E> ReactorBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities) {
        return new ReactorBatchEntitySaveCommand<>(owner, delegate.saveEntitiesCommand(entities));
    }

    public <E> Mono<BatchSaveResult<E>> saveEntities(Iterable<E> entities, SaveMode mode, AssociatedSaveMode associatedMode) {
        return saveEntitiesCommand(entities).setMode(mode).setAssociatedModeAll(associatedMode).execute();
    }

    public <E> Mono<SimpleSaveResult<E>> save(E entity) {
        return owner.submit(scope -> scope.bind(delegate).save(entity));
    }

    public <E> Mono<SimpleSaveResult<E>> save(E entity, SaveMode mode, AssociatedSaveMode associatedMode) {
        return owner.submit(scope -> scope.bind(delegate).save(entity, mode, associatedMode));
    }

    public Mono<DeleteResult> delete(Class<?> type, Object id) {
        return owner.submit(scope -> scope.bind(delegate).delete(type, id));
    }

    public Mono<DeleteResult> delete(Class<?> type, Object id, DeleteMode mode) {
        return owner.submit(scope -> scope.bind(delegate).delete(type, id, mode));
    }

    public ReactorDeleteCommand deleteCommand(Class<?> type, Object id) {
        return new ReactorDeleteCommand(owner, delegate.deleteCommand(type, id));
    }

    public ReactorDeleteCommand deleteCommand(Class<?> type, Object id, DeleteMode mode) {
        return new ReactorDeleteCommand(owner, delegate.deleteCommand(type, id, mode));
    }

    public Mono<DeleteResult> deleteAll(Class<?> type, Iterable<?> ids) {
        return deleteAllCommand(type, ids).execute();
    }

    public Mono<DeleteResult> deleteAll(Class<?> type, Iterable<?> ids, DeleteMode mode) {
        return deleteAllCommand(type, ids).setMode(mode).execute();
    }

    public ReactorDeleteCommand deleteAllCommand(Class<?> type, Iterable<?> ids) {
        return new ReactorDeleteCommand(owner, delegate.deleteAllCommand(type, ids));
    }
}
