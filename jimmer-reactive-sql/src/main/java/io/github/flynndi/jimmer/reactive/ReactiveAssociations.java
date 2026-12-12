// Jimmer Reactive: Adapt Jimmer's Associations shortcuts to asynchronous commands on the client connection.
package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.lang.NewChain;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;

import java.util.Collection;
import java.util.concurrent.CompletionStage;

/**
 * Direct middle-table operations. Two ID collections form a Cartesian product,
 * while a collection of tuples specifies exact pairs. Duplicates are ignored.
 * Use a caller-managed transaction for atomic batches and replacements.
 */
public interface ReactiveAssociations {

    @NewChain
    ReactiveAssociations reverse();

    @NewChain
    default ReactiveAssociations ignoreConflict() {
        return ignoreConflict(true);
    }

    @NewChain
    ReactiveAssociations ignoreConflict(boolean ignoreConflict);

    @NewChain
    default ReactiveAssociations deleteUnnecessary() {
        return deleteUnnecessary(true);
    }

    @NewChain
    ReactiveAssociations deleteUnnecessary(boolean deleteUnnecessary);

    default CompletionStage<Integer> insert(Object sourceId, Object targetId) {
        return saveCommand(sourceId, targetId)
                .ignoreConflict(false)
                .deleteUnnecessary(false)
                .execute();
    }

    default CompletionStage<Integer> insertIfAbsent(Object sourceId, Object targetId) {
        return saveCommand(sourceId, targetId)
                .ignoreConflict(true)
                .deleteUnnecessary(false)
                .execute();
    }

    default CompletionStage<Integer> replace(Object sourceId, Object targetId) {
        return saveCommand(sourceId, targetId)
                .ignoreConflict(true)
                .deleteUnnecessary(true)
                .execute();
    }

    default CompletionStage<Integer> insertAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return saveAllCommand(sourceIds, targetIds)
                .ignoreConflict(false)
                .deleteUnnecessary(false)
                .execute();
    }

    default CompletionStage<Integer> insertAllIfAbsent(Collection<?> sourceIds, Collection<?> targetIds) {
        return saveAllCommand(sourceIds, targetIds)
                .ignoreConflict(true)
                .deleteUnnecessary(false)
                .execute();
    }

    default CompletionStage<Integer> replaceAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return saveAllCommand(sourceIds, targetIds)
                .ignoreConflict(true)
                .deleteUnnecessary(true)
                .execute();
    }

    default CompletionStage<Integer> insertAll(Collection<Tuple2<?, ?>> idTuples) {
        return saveAllCommand(idTuples)
                .ignoreConflict(false)
                .deleteUnnecessary(false)
                .execute();
    }

    default CompletionStage<Integer> insertAllIfAbsent(Collection<Tuple2<?, ?>> idTuples) {
        return saveAllCommand(idTuples)
                .ignoreConflict(true)
                .deleteUnnecessary(false)
                .execute();
    }

    default CompletionStage<Integer> replaceAll(Collection<Tuple2<?, ?>> idTuples) {
        return saveAllCommand(idTuples)
                .ignoreConflict(true)
                .deleteUnnecessary(true)
                .execute();
    }

    default CompletionStage<Integer> save(Object sourceId, Object targetId) {
        return saveCommand(sourceId, targetId).execute();
    }

    default CompletionStage<Integer> saveAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return saveAllCommand(sourceIds, targetIds).execute();
    }

    default CompletionStage<Integer> saveAll(Collection<Tuple2<?, ?>> idTuples) {
        return saveAllCommand(idTuples).execute();
    }

    ReactiveAssociationSaveCommand saveCommand(Object sourceId, Object targetId);

    ReactiveAssociationSaveCommand saveAllCommand(Collection<?> sourceIds, Collection<?> targetIds);

    ReactiveAssociationSaveCommand saveAllCommand(Collection<Tuple2<?, ?>> idTuples);

    default CompletionStage<Integer> delete(Object sourceId, Object targetId) {
        return deleteCommand(sourceId, targetId).execute();
    }

    default CompletionStage<Integer> deleteAll(Collection<?> sourceIds, Collection<?> targetIds) {
        return deleteAllCommand(sourceIds, targetIds).execute();
    }

    default CompletionStage<Integer> deleteAll(Collection<Tuple2<?, ?>> idTuples) {
        return deleteAllCommand(idTuples).execute();
    }

    ReactiveExecutable<Integer> deleteCommand(Object sourceId, Object targetId);

    ReactiveExecutable<Integer> deleteAllCommand(Collection<?> sourceIds, Collection<?> targetIds);

    ReactiveExecutable<Integer> deleteAllCommand(Collection<Tuple2<?, ?>> idTuples);
}
