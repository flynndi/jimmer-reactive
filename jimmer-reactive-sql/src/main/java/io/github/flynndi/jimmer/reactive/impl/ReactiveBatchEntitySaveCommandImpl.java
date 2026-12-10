package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.impl.mutation.Shape;
import org.babyfish.jimmer.sql.ast.mutation.*;
import org.babyfish.jimmer.sql.exception.ExecutionException;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

record ReactiveBatchEntitySaveCommandImpl<E>(
        QueryExecution execution, List<E> entities, ReactiveSaveOptions options
) implements ReactiveBatchEntitySaveCommand<E> {

    static <E> ReactiveBatchEntitySaveCommand<E> of(QueryExecution execution, Iterable<E> entities) {
        var copy = new ArrayList<E>();
        ImmutableType type = null;
        for (E entity : entities) {
            if (!(entity instanceof ImmutableSpi spi) || entity instanceof DraftSpi || !spi.__type().isEntity()) {
                throw new IllegalArgumentException("Expected an immutable entity in saveEntitiesCommand");
            }
            if (type != null && type != spi.__type()) {
                throw new IllegalArgumentException("All entities in a save batch must have the same type");
            }
            type = spi.__type();
            copy.add(entity);
        }
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, List.copyOf(copy), ReactiveSaveOptions.defaults(execution.client()));
    }

    @Override
    public ReactiveBatchEntitySaveCommand<E> setMode(SaveMode mode) {
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities, options.withMode(mode));
    }

    @Override
    public ReactiveBatchEntitySaveCommand<E> setAssociatedModeAll(AssociatedSaveMode mode) {
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities, options.withAssociatedMode(mode));
    }

    @Override
    public ReactiveBatchEntitySaveCommand<E> setTransactionRequired(boolean required) {
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities, options.withTransactionRequired(required));
    }

    @Override
    public ReactiveBatchEntitySaveCommand<E> setConstraintViolationTranslatable(boolean translatable) {
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities, options.withConstraintViolationTranslatable(translatable));
    }

    @Override
    public CompletionStage<BatchSaveResult<E>> execute() {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            if (entities.isEmpty()) {
                return CompletableFuture.completedFuture(new BatchSaveResult<>(Map.of(), List.of()));
            }
            ReactiveSaveOptions.validateEntityListeners(execution.client(), ((ImmutableSpi) entities.getFirst()).__type());
            for (E entity : entities) {
                var spi = (ImmutableSpi) entity;
                for (var prop : spi.__type().getProps().values()) {
                    if (prop.isAssociation(TargetLevel.ENTITY) && spi.__isLoaded(prop.getId())) {
                        throw new UnsupportedOperationException("Batch saving associations is unsupported: " + prop);
                    }
                }
            }
            var work = prepare();
            return execution.onConnection(existing, statements -> {
                statements.checkTransaction(options.transactionRequired());
                return SaveErrors.execute(statements, execution.client(), null, options.mode(), options.constraintViolationTranslatable(),
                        () -> work.apply(statements));
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private Function<StatementExecution, CompletionStage<BatchSaveResult<E>>> prepare() {
        if (options.mode() != SaveMode.INSERT_ONLY) {
            var plans = entities.stream().map(e -> ScalarSaves.prepare(execution.client(), e, options.mode())).toList();
            return statements -> {
                var items = new ArrayList<BatchSaveResult.Item<E>>();
                var counts = new LinkedHashMap<AffectedTable, Integer>();
                CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
                for (var plan : plans) {
                    stage = stage.thenCompose(ignored -> plan.execute(statements).thenAccept(result -> {
                        items.add(new BatchSaveResult.Item<>(result.getOriginalEntity(), result.getModifiedEntity(), result.isAccepted()));
                        result.getAffectedRowCountMap().forEach((table, count) -> counts.merge(table, count, Integer::sum));
                    }));
                }
                return stage.thenApply(ignored -> new BatchSaveResult<>(counts, items));
            };
        }

        var client = execution.client();
        var type = ((ImmutableSpi) entities.getFirst()).__type();
        var full = Shape.fullOf(client, type.getJavaClass());
        var groups = new LinkedHashMap<Shape, Batch<E>>();
        var assignedIds = new HashSet<>();
        for (int i = 0; i < entities.size(); i++) {
            E entity = entities.get(i);
            var spi = (ImmutableSpi) entity;
            var id = spi.__type().getIdProp();
            if (!spi.__isLoaded(id.getId()) && !execution.client().getDialect().isInsertBatchReturningByOrderSupported()) {
                throw new UnsupportedOperationException("The dialect does not guarantee ordered generated IDs for batched inserts");
            }
            if (spi.__isLoaded(id.getId()) && !assignedIds.add(spi.__get(id.getId()))) {
                throw new IllegalArgumentException("Duplicate ID in INSERT_ONLY batch: " + spi.__get(id.getId()));
            }
            var shape = InsertPlan.batchShape(client, full, spi);
            var batch = groups.computeIfAbsent(shape,
                    key -> new Batch<>(InsertPlan.batchTemplate(client, key), new ArrayList<>()));
            batch.rows().add(new Row<>(i, entity, batch.template().mapper().variables(spi)));
        }
        return statements -> {
            List<BatchSaveResult.Item<E>> items = new ArrayList<>(Collections.nCopies(entities.size(), null));
            CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
            for (var batch : groups.values()) {
                var group = batch.rows();
                stage = stage.thenCompose(ignored -> statements.insertBatch(batch.template(),
                        group.stream().map(Row::variables).toList()).thenAccept(rows -> {
                    // Vert.x supplies one result set per tuple. Keep input positions across shape groups.
                    if (rows.size() != group.size()) {
                        throw new ExecutionException("Expected one batch result for each input");
                    }
                    for (int i = 0; i < rows.size(); i++) {
                        var row = group.get(i);
                        items.set(row.index(), row.finish(rows.get(i)));
                    }
                }));
            }
            return stage.thenApply(ignored -> new BatchSaveResult<>(Map.of(AffectedTable.of(type), items.size()), items));
        };
    }

    private record Batch<E>(InsertPlan.Template template, List<Row<E>> rows) {}

    private record Row<E>(int index, E entity, List<Object> variables) {
        BatchSaveResult.Item<E> finish(ReactiveResultSet result) {
            if (result.rows().size() != 1) {
                throw new ExecutionException("Expected one RETURNING row for batch input " + index);
            }
            Object value;
            try {
                value = result.rows().getFirst().get(0);
            } catch (IndexOutOfBoundsException ex) {
                throw new ExecutionException("Missing RETURNING ID column for batch input " + index, ex);
            }
            if (!(value instanceof Long id)) {
                throw new ExecutionException("Expected a non-null bigint ID for batch input " + index);
            }
            var spi = (ImmutableSpi) entity;
            var idProp = spi.__type().getIdProp().getId();
            if (spi.__isLoaded(idProp) && !id.equals(spi.__get(idProp))) {
                throw new ExecutionException("Batched INSERT returned a different ID for its input");
            }
            return new BatchSaveResult.Item<>(entity, InsertResult.finish(entity, id, null).getModifiedEntity());
        }
    }
}
