package io.github.flynndi.jimmer.reactive.quarkus;

import java.util.Collection;

import org.babyfish.jimmer.sql.ast.tuple.Tuple2;

import io.github.flynndi.jimmer.reactive.ReactiveAssociations;
import io.github.flynndi.jimmer.reactive.ReactiveExecutable;
import io.smallrye.mutiny.Uni;

/** Association commands and shortcuts use the same options as the underlying reactive client. */
public final class MutinyAssociations {

    private final ReactiveAssociations delegate;

    MutinyAssociations(ReactiveAssociations delegate) {
        this.delegate = delegate;
    }

    public MutinyAssociations reverse() {
        return new MutinyAssociations(delegate.reverse());
    }

    public MutinyAssociations ignoreConflict() {
        return ignoreConflict(true);
    }

    public MutinyAssociations ignoreConflict(boolean ignoreConflict) {
        return new MutinyAssociations(delegate.ignoreConflict(ignoreConflict));
    }

    public MutinyAssociations deleteUnnecessary() {
        return deleteUnnecessary(true);
    }

    public MutinyAssociations deleteUnnecessary(boolean deleteUnnecessary) {
        return new MutinyAssociations(delegate.deleteUnnecessary(deleteUnnecessary));
    }

    public Uni<Integer> insert(Object sourceId, Object targetId) {
        return Uni.createFrom().completionStage(() -> delegate.insert(sourceId, targetId));
    }

    public Uni<Integer> insertIfAbsent(Object sourceId, Object targetId) {
        return Uni.createFrom().completionStage(() -> delegate.insertIfAbsent(sourceId, targetId));
    }

    public Uni<Integer> replace(Object sourceId, Object targetId) {
        return Uni.createFrom().completionStage(() -> delegate.replace(sourceId, targetId));
    }

    public Uni<Integer> insertAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return Uni.createFrom().completionStage(() -> delegate.insertAll(sourceIds, targetIds));
    }

    public Uni<Integer> insertAllIfAbsent(Collection<?> sourceIds, Collection<?> targetIds) {
        return Uni.createFrom().completionStage(() -> delegate.insertAllIfAbsent(sourceIds, targetIds));
    }

    public Uni<Integer> replaceAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return Uni.createFrom().completionStage(() -> delegate.replaceAll(sourceIds, targetIds));
    }

    public Uni<Integer> insertAll(Collection<Tuple2<?, ?>> idTuples) {
        return Uni.createFrom().completionStage(() -> delegate.insertAll(idTuples));
    }

    public Uni<Integer> insertAllIfAbsent(Collection<Tuple2<?, ?>> idTuples) {
        return Uni.createFrom().completionStage(() -> delegate.insertAllIfAbsent(idTuples));
    }

    public Uni<Integer> replaceAll(Collection<Tuple2<?, ?>> idTuples) {
        return Uni.createFrom().completionStage(() -> delegate.replaceAll(idTuples));
    }

    public Uni<Integer> save(Object sourceId, Object targetId) {
        return Uni.createFrom().completionStage(() -> delegate.save(sourceId, targetId));
    }

    public Uni<Integer> saveAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return Uni.createFrom().completionStage(() -> delegate.saveAll(sourceIds, targetIds));
    }

    public Uni<Integer> saveAll(Collection<Tuple2<?, ?>> idTuples) {
        return Uni.createFrom().completionStage(() -> delegate.saveAll(idTuples));
    }

    public MutinyAssociationSaveCommand saveCommand(Object sourceId, Object targetId) {
        return new MutinyAssociationSaveCommand(delegate.saveCommand(sourceId, targetId));
    }

    public MutinyAssociationSaveCommand saveAllCommand(Collection<?> sourceIds, Collection<?> targetIds) {
        return new MutinyAssociationSaveCommand(delegate.saveAllCommand(sourceIds, targetIds));
    }

    public MutinyAssociationSaveCommand saveAllCommand(Collection<Tuple2<?, ?>> idTuples) {
        return new MutinyAssociationSaveCommand(delegate.saveAllCommand(idTuples));
    }

    public Uni<Integer> delete(Object sourceId, Object targetId) {
        return Uni.createFrom().completionStage(() -> delegate.delete(sourceId, targetId));
    }

    public Uni<Integer> deleteAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return Uni.createFrom().completionStage(() -> delegate.deleteAll(sourceIds, targetIds));
    }

    public Uni<Integer> deleteAll(Collection<Tuple2<?, ?>> idTuples) {
        return Uni.createFrom().completionStage(() -> delegate.deleteAll(idTuples));
    }

    public MutinyExecutable<Integer> deleteCommand(Object sourceId, Object targetId) {
        return deleteCommand(delegate.deleteCommand(sourceId, targetId));
    }

    public MutinyExecutable<Integer> deleteAllCommand(Collection<?> sourceIds, Collection<?> targetIds) {
        return deleteCommand(delegate.deleteAllCommand(sourceIds, targetIds));
    }

    public MutinyExecutable<Integer> deleteAllCommand(Collection<Tuple2<?, ?>> idTuples) {
        return deleteCommand(delegate.deleteAllCommand(idTuples));
    }

    private static MutinyExecutable<Integer> deleteCommand(ReactiveExecutable<Integer> command) {
        return () -> Uni.createFrom().completionStage(command::execute);
    }
}
