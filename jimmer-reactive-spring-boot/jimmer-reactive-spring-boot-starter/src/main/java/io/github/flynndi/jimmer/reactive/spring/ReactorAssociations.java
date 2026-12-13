package io.github.flynndi.jimmer.reactive.spring;

import java.util.Collection;

import org.babyfish.jimmer.sql.ast.tuple.Tuple2;

import io.github.flynndi.jimmer.reactive.ReactiveAssociations;
import reactor.core.publisher.Mono;

/** Association commands and shortcuts use the same options as the underlying reactive client. */
public final class ReactorAssociations {

    private final ReactorJSqlClient owner;
    private final ReactiveAssociations delegate;

    ReactorAssociations(ReactorJSqlClient owner, ReactiveAssociations delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public ReactorAssociations reverse() {
        return new ReactorAssociations(owner, delegate.reverse());
    }

    public ReactorAssociations ignoreConflict() {
        return ignoreConflict(true);
    }

    public ReactorAssociations ignoreConflict(boolean ignoreConflict) {
        return new ReactorAssociations(owner, delegate.ignoreConflict(ignoreConflict));
    }

    public ReactorAssociations deleteUnnecessary() {
        return deleteUnnecessary(true);
    }

    public ReactorAssociations deleteUnnecessary(boolean deleteUnnecessary) {
        return new ReactorAssociations(owner, delegate.deleteUnnecessary(deleteUnnecessary));
    }

    public Mono<Integer> insert(Object sourceId, Object targetId) {
        return owner.submit(scope -> scope.bind(delegate).insert(sourceId, targetId));
    }

    public Mono<Integer> insertIfAbsent(Object sourceId, Object targetId) {
        return owner.submit(scope -> scope.bind(delegate).insertIfAbsent(sourceId, targetId));
    }

    public Mono<Integer> replace(Object sourceId, Object targetId) {
        return owner.submit(scope -> scope.bind(delegate).replace(sourceId, targetId));
    }

    public Mono<Integer> insertAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return owner.submit(scope -> scope.bind(delegate).insertAll(sourceIds, targetIds));
    }

    public Mono<Integer> insertAllIfAbsent(Collection<?> sourceIds, Collection<?> targetIds) {
        return owner.submit(scope -> scope.bind(delegate).insertAllIfAbsent(sourceIds, targetIds));
    }

    public Mono<Integer> replaceAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return owner.submit(scope -> scope.bind(delegate).replaceAll(sourceIds, targetIds));
    }

    public Mono<Integer> insertAll(Collection<Tuple2<?, ?>> idTuples) {
        return owner.submit(scope -> scope.bind(delegate).insertAll(idTuples));
    }

    public Mono<Integer> insertAllIfAbsent(Collection<Tuple2<?, ?>> idTuples) {
        return owner.submit(scope -> scope.bind(delegate).insertAllIfAbsent(idTuples));
    }

    public Mono<Integer> replaceAll(Collection<Tuple2<?, ?>> idTuples) {
        return owner.submit(scope -> scope.bind(delegate).replaceAll(idTuples));
    }

    public Mono<Integer> save(Object sourceId, Object targetId) {
        return owner.submit(scope -> scope.bind(delegate).save(sourceId, targetId));
    }

    public Mono<Integer> saveAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return owner.submit(scope -> scope.bind(delegate).saveAll(sourceIds, targetIds));
    }

    public Mono<Integer> saveAll(Collection<Tuple2<?, ?>> idTuples) {
        return owner.submit(scope -> scope.bind(delegate).saveAll(idTuples));
    }

    public ReactorAssociationSaveCommand saveCommand(Object sourceId, Object targetId) {
        return new ReactorAssociationSaveCommand(owner, delegate.saveCommand(sourceId, targetId));
    }

    public ReactorAssociationSaveCommand saveAllCommand(Collection<?> sourceIds, Collection<?> targetIds) {
        return new ReactorAssociationSaveCommand(owner, delegate.saveAllCommand(sourceIds, targetIds));
    }

    public ReactorAssociationSaveCommand saveAllCommand(Collection<Tuple2<?, ?>> idTuples) {
        return new ReactorAssociationSaveCommand(owner, delegate.saveAllCommand(idTuples));
    }

    public Mono<Integer> delete(Object sourceId, Object targetId) {
        return owner.submit(scope -> scope.bind(delegate).delete(sourceId, targetId));
    }

    public Mono<Integer> deleteAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return owner.submit(scope -> scope.bind(delegate).deleteAll(sourceIds, targetIds));
    }

    public Mono<Integer> deleteAll(Collection<Tuple2<?, ?>> idTuples) {
        return owner.submit(scope -> scope.bind(delegate).deleteAll(idTuples));
    }

    public ReactorExecutable<Integer> deleteCommand(Object sourceId, Object targetId) {
        return owner.prepare(delegate.deleteCommand(sourceId, targetId));
    }

    public ReactorExecutable<Integer> deleteAllCommand(Collection<?> sourceIds, Collection<?> targetIds) {
        return owner.prepare(delegate.deleteAllCommand(sourceIds, targetIds));
    }

    public ReactorExecutable<Integer> deleteAllCommand(Collection<Tuple2<?, ?>> idTuples) {
        return owner.prepare(delegate.deleteAllCommand(idTuples));
    }
}
