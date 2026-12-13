// Jimmer Reactive: Adapt AssociationsImpl to immutable commands sharing the client's reactive connection.
package io.github.flynndi.jimmer.reactive.impl;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;

import io.github.flynndi.jimmer.reactive.ReactiveAssociationSaveCommand;
import io.github.flynndi.jimmer.reactive.ReactiveAssociations;
import io.github.flynndi.jimmer.reactive.ReactiveExecutable;

record ReactiveAssociationsImpl(
        QueryExecution execution, AssociationType type, boolean reversed,
        boolean defaultIgnoreConflict, boolean defaultDeleteUnnecessary) implements ReactiveAssociations {

    ReactiveAssociationsImpl(QueryExecution execution, AssociationType type) {
        this(execution, type, false, false, false);
        if (type.getMiddleTable(execution.client().getMetadataStrategy()).isReadonly()) {
            throw new IllegalArgumentException("The middle table of " + type.getBaseProp() + " is read-only");
        }
    }

    ReactiveAssociationsImpl withExecution(QueryExecution execution) {
        return new ReactiveAssociationsImpl(execution, type, reversed, defaultIgnoreConflict, defaultDeleteUnnecessary);
    }

    @Override
    public ReactiveAssociations reverse() {
        return new ReactiveAssociationsImpl(execution, type, !reversed, defaultIgnoreConflict, defaultDeleteUnnecessary);
    }

    @Override
    public ReactiveAssociations ignoreConflict(boolean ignore) {
        return new ReactiveAssociationsImpl(execution, type, reversed, ignore, defaultDeleteUnnecessary);
    }

    @Override
    public ReactiveAssociations deleteUnnecessary(boolean delete) {
        return new ReactiveAssociationsImpl(execution, type, reversed, defaultIgnoreConflict, delete);
    }

    @Override
    public ReactiveAssociationSaveCommand saveCommand(Object sourceId, Object targetId) {
        return saveAllCommand(List.of(new Tuple2<>(sourceId, targetId)));
    }

    @Override
    public ReactiveAssociationSaveCommand saveAllCommand(Collection<?> sourceIds, Collection<?> targetIds) {
        return new ReactiveAssociationSaveCommandImpl(this, cartesianProduct(sourceIds, targetIds), null, null);
    }

    @Override
    public ReactiveAssociationSaveCommand saveAllCommand(Collection<Tuple2<?, ?>> tuples) {
        return new ReactiveAssociationSaveCommandImpl(this, pairs(tuples), null, null);
    }

    @Override
    public ReactiveExecutable<Integer> deleteCommand(Object sourceId, Object targetId) {
        return deleteAllCommand(List.of(new Tuple2<>(sourceId, targetId)));
    }

    @Override
    public ReactiveExecutable<Integer> deleteAllCommand(Collection<?> sourceIds, Collection<?> targetIds) {
        var pairs = cartesianProduct(sourceIds, targetIds);
        return new ReactiveStatements.Prepared<>(execution, scope -> withExecution(scope).execute(pairs, true, false, false));
    }

    @Override
    public ReactiveExecutable<Integer> deleteAllCommand(Collection<Tuple2<?, ?>> tuples) {
        var pairs = pairs(tuples);
        return new ReactiveStatements.Prepared<>(execution, scope -> withExecution(scope).execute(pairs, true, false, false));
    }

    private List<Tuple2<Object, Object>> cartesianProduct(Collection<?> sourceIds, Collection<?> targetIds) {
        if (sourceIds.isEmpty() || targetIds.isEmpty())
            return List.of();
        var sources = ids(sourceIds, true);
        var targets = ids(targetIds, false);
        var pairs = new ArrayList<Tuple2<Object, Object>>();
        for (var source : sources) {
            for (var target : targets) {
                pairs.add(new Tuple2<>(source, target));
            }
        }
        return List.copyOf(pairs);
    }

    private Set<Object> ids(Collection<?> ids, boolean source) {
        Set<Object> unique = new LinkedHashSet<>();
        for (var id : ids)
            unique.add(convert(id, source));
        return unique;
    }

    private List<Tuple2<Object, Object>> pairs(Collection<Tuple2<?, ?>> tuples) {
        var unique = new LinkedHashSet<Tuple2<Object, Object>>();
        for (var tuple : tuples) {
            if (tuple == null)
                throw new IllegalArgumentException("An ID pair cannot be null");
            unique.add(new Tuple2<>(convert(tuple.get_1(), true), convert(tuple.get_2(), false)));
        }
        return List.copyOf(unique);
    }

    private Object convert(Object id, boolean source) {
        var endpoint = source != reversed ? type.getSourceType() : type.getTargetType();
        return ReactiveEntitiesImpl.convertId(endpoint, id, source ? "sourceId" : "targetId");
    }

    CompletionStage<Integer> execute(
            List<Tuple2<Object, Object>> pairs, boolean delete, boolean ignoreConflict, boolean deleteUnnecessary) {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            if (pairs.isEmpty())
                return CompletableFuture.completedFuture(0);
            var client = execution.client();
            // Resolve every ID and SQL parameter before any part of a replacement can run.
            var operator = new ReactiveMiddleTableOperator(client, type, reversed);
            var sql = operator.render(pairs, delete, ignoreConflict, deleteUnnecessary);
            return execution.onConnection(existing,
                    current -> current.mutateObserved(client, operator.observedProperty(), statements -> {
                        statements.checkTransaction(client.isMutationTransactionRequired());
                        CompletionStage<Integer> count = CompletableFuture.completedFuture(0);
                        for (var statement : sql) {
                            count = count.thenCompose(total -> statement.apply(statements)
                                    .thenApply(changed -> Math.addExact(total, changed)));
                        }
                        return count;
                    }));
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }
}
