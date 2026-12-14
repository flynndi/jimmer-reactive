package io.github.flynndi.jimmer.reactive.impl;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.mutation.GeneratedIds;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.impl.mutation.Shape;
import org.babyfish.jimmer.sql.ast.mutation.*;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.meta.impl.SequenceIdGenerator;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

record ReactiveBatchEntitySaveCommandImpl<E>(
        QueryExecution execution, List<E> entities, ReactiveSaveOptions options) implements ReactiveBatchEntitySaveCommand<E> {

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
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, List.copyOf(copy),
                ReactiveSaveOptions.defaults(execution.client()));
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
    public ReactiveBatchEntitySaveCommand<E> setTypeChangeAllowed(boolean allowed) {
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities, options.withTypeChangeAllowed(allowed));
    }

    @Override
    public ReactiveBatchEntitySaveCommand<E> setSaveReturningEnabled(boolean enabled) {
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities, options.withSaveReturningEnabled(enabled));
    }

    @Override
    public ReactiveBatchEntitySaveCommand<E> setSaveResultReadsAllProperties(boolean readsAllProperties) {
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities,
                options.withSaveResultReadsAllProperties(readsAllProperties));
    }

    @Override
    public ReactiveBatchEntitySaveCommand<E> setConstraintViolationTranslatable(boolean translatable) {
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities,
                options.withConstraintViolationTranslatable(translatable));
    }

    @Override
    public ReactiveBatchEntitySaveCommand<E> addExceptionTranslator(ReactiveExceptionTranslator<?> translator) {
        if (translator == null)
            return this;
        return new ReactiveBatchEntitySaveCommandImpl<>(execution, entities, options.withExceptionTranslator(translator));
    }

    @Override
    public CompletionStage<BatchSaveResult<E>> execute() {
        return execute(null);
    }

    @Override
    public CompletionStage<BatchSaveResult<E>> execute(@Nullable Fetcher<E> fetcher) {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            if (entities.isEmpty()) {
                return CompletableFuture.completedFuture(new BatchSaveResult<>(Map.of(), List.of()));
            }
            var client = execution.client();
            var type = ((ImmutableSpi) entities.getFirst()).__type();
            boolean trigger = client.hasTransactionListeners(type);
            var inputs = SavePreProcessors.process(client, entities, options);
            boolean graph = false;
            for (E entity : inputs) {
                var spi = (ImmutableSpi) entity;
                for (var prop : spi.__type().getProps().values()) {
                    if (prop.isAssociation(TargetLevel.ENTITY) && spi.__isLoaded(prop.getId())) {
                        if (!prop.isReferenceList(TargetLevel.ENTITY)) {
                            throw new UnsupportedOperationException("Batch saving associations is unsupported: " + prop);
                        }
                        graph = true;
                    }
                }
            }
            if (graph) {
                var writes = new ArrayList<ReactiveSimpleEntitySaveCommandImpl.Prepared<E>>(inputs.size());
                for (int i = 0; i < inputs.size(); i++) {
                    writes.add(new ReactiveSimpleEntitySaveCommandImpl<>(execution, entities.get(i), options)
                            .prepare(inputs.get(i), fetcher));
                }
                return execution.onMutationConnection(existing, options.exceptionTranslator(), statements -> {
                    writes.forEach(plan -> plan.validate(statements));
                    return writeRows(writes.size(), i -> writes.get(i).write().apply(statements));
                });
            }
            boolean loadOriginals = options.mode() != SaveMode.INSERT_ONLY
                    && (trigger || client.getDraftInterceptor(type) != null);
            var projection = SaveResultFetch.of(execution, options, type, fetcher);
            var work = loadOriginals ? null : prepare(inputs, projection, trigger);
            return execution.onMutationConnection(existing, options.exceptionTranslator(), statements -> {
                statements.checkTransaction(options.transactionRequired() || trigger);
                if (options.mode() != SaveMode.UPDATE_ONLY &&
                        inputs.stream().anyMatch(input -> GeneratedIds.requiresKey(client, (ImmutableSpi) input))) {
                    statements.checkGeneratedKeys();
                }
                return SaveErrors.execute(statements, execution.client(), null, options.mode(),
                        options.constraintViolationTranslatable(),
                        () -> {
                            var saved = work != null ? work.apply(statements)
                                    : SaveInterceptors.prepare(client, statements, inputs, options, trigger)
                                            .thenCompose(changes -> intercepted(changes, statements, projection, trigger));
                            return projection == null ? saved
                                    : saved.thenCompose(result -> projection.finish(statements, result));
                        });
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private CompletionStage<BatchSaveResult<E>> intercepted(
            List<SaveInterceptors.Change<E>> changes, StatementExecution statements, @Nullable SaveResultFetch<E> projection,
            boolean trigger) {
        var plans = changes.stream().map(change -> ScalarSaves.prepare(execution.client(), change.entity(),
                options.withMode(change.writeMode(options.mode())), projection)).toList();
        return writeRows(statements, plans, changes, trigger);
    }

    private CompletionStage<BatchSaveResult<E>> writeRows(StatementExecution statements, List<ScalarSaves<E>> plans,
            List<SaveInterceptors.Change<E>> changes, boolean trigger) {
        // A later row can require a locked lookup even if the first one uses native UPSERT.
        statements.checkTransaction(plans.stream().anyMatch(ScalarSaves::needsTransaction));
        var snapshots = trigger ? new HashMap<Object, ImmutableSpi>() : null;
        return writeRows(plans.size(), i -> {
            var plan = plans.get(i);
            var change = changes != null ? changes.get(i) : null;
            var saved = change == null ? plan.execute(statements) : plan.executeIntercepted(statements, change);
            return saved.thenApply(result -> {
                if (trigger && result.getTotalAffectedRowCount() != 0) {
                    // Multiple inputs can target the same row, even with different lookup keys.
                    var row = (ImmutableSpi) result.getModifiedEntity();
                    var id = row.__get(row.__type().getIdProp().getId());
                    var before = snapshots.getOrDefault(id, change != null ? change.original() : null);
                    ReactiveMutationTrigger.fire(statements, execution.client(), before, row);
                    snapshots.put(id,
                            before != null && before.__type() == row.__type() ? ImmutableObjects.merge(before, row) : row);
                }
                return result;
            });
        });
    }

    private CompletionStage<BatchSaveResult<E>> writeRows(
            int size, java.util.function.IntFunction<CompletionStage<SimpleSaveResult<E>>> write) {
        var items = new ArrayList<BatchSaveResult.Item<E>>(size);
        var counts = new LinkedHashMap<AffectedTable, Integer>();
        CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
        for (int i = 0; i < size; i++) {
            int index = i;
            E original = entities.get(i);
            stage = stage.thenCompose(ignored -> write.apply(index).thenAccept(result -> {
                items.add(new BatchSaveResult.Item<>(original,
                        result.isAccepted() ? result.getModifiedEntity() : original, result.isAccepted()));
                result.getAffectedRowCountMap().forEach((table, count) -> counts.merge(table, count, Integer::sum));
            }));
        }
        return stage.thenApply(ignored -> new BatchSaveResult<>(counts, items));
    }

    @SuppressWarnings("unchecked")
    private Function<StatementExecution, CompletionStage<BatchSaveResult<E>>> prepare(
            List<E> inputs, @Nullable SaveResultFetch<E> projection, boolean trigger) {
        if (options.mode() != SaveMode.INSERT_ONLY) {
            return singleWrites(inputs, projection, false);
        }
        var client = execution.client();
        var type = ((ImmutableSpi) entities.getFirst()).__type();
        var dialect = client.getDialect();
        boolean orderedBatch = !trigger && !dialect.isBatchDumb() && dialect.isInsertReturningSupported() &&
                dialect.isInsertBatchReturningByOrderSupported() && type.getVersionProp() == null &&
                !(client.getGeneratorContext().getIdGenerator(type) instanceof SequenceIdGenerator);
        var processed = new ArrayList<E>(inputs.size());
        var assignedIds = new HashSet<>();
        var id = type.getIdProp().getId();
        for (var input : SaveInterceptors.inserts(client, inputs)) {
            var spi = GeneratedIds.forInsert(client, (ImmutableSpi) input);
            if (spi.__isLoaded(id) && !assignedIds.add(spi.__get(id))) {
                throw new IllegalArgumentException("Duplicate ID in INSERT_ONLY batch: " + spi.__get(id));
            }
            processed.add((E) spi);
        }
        if (!orderedBatch)
            return singleWrites(processed, projection, trigger);
        return statements -> {
            if (!statements.connection().supportsBatchReturning())
                return singleWrites(processed, projection, false).apply(statements);
            List<BatchSaveResult.Item<E>> items = new ArrayList<>(Collections.nCopies(entities.size(), null));
            CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
            for (var batch : batches(type, processed, projection)) {
                var group = batch.rows();
                stage = stage.thenCompose(ignored -> statements.insertBatch(batch.template(),
                        group.stream().map(Row::variables).toList()).thenAccept(rows -> {
                            // Keep input positions across shape groups.
                            if (rows.size() != group.size()) {
                                throw new ExecutionException("Expected one batch result for each input");
                            }
                            for (int i = 0; i < rows.size(); i++) {
                                var row = group.get(i);
                                items.set(row.index(), row.finish(entities.get(row.index()), rows.get(i), projection));
                            }
                        }));
            }
            return stage.thenApply(ignored -> new BatchSaveResult<>(Map.of(AffectedTable.of(type), items.size()), items));
        };
    }

    private Collection<Batch<E>> batches(ImmutableType type, List<E> processed, @Nullable SaveResultFetch<E> projection) {
        var client = execution.client();
        var full = Shape.fullOf(client, type.getJavaClass());
        var groups = new LinkedHashMap<Shape, Batch<E>>();
        for (int i = 0; i < processed.size(); i++) {
            E entity = processed.get(i);
            var spi = (ImmutableSpi) entity;
            var shape = InsertPlan.batchShape(client, full, spi);
            var batch = groups.computeIfAbsent(shape,
                    key -> new Batch<>(InsertPlan.batchTemplate(client, key,
                            projection != null ? projection.returning() : List.of()), new ArrayList<>()));
            batch.rows().add(new Row<>(i, entity, batch.template().mapper().variables(spi)));
        }
        return groups.values();
    }

    // Prepare all rows before submitting the first. Each write gets its own ID on the same connection.
    private Function<StatementExecution, CompletionStage<BatchSaveResult<E>>> singleWrites(
            List<E> processed, @Nullable SaveResultFetch<E> projection, boolean trigger) {
        var plans = processed.stream().map(e -> ScalarSaves.prepare(execution.client(), e, options, projection)).toList();
        return statements -> writeRows(statements, plans, null, trigger);
    }

    private record Batch<E>(InsertPlan.Template template, List<Row<E>> rows) {
    }

    private record Row<E>(int index, E entity, List<Object> variables) {
        BatchSaveResult.Item<E> finish(E original, ReactiveResultSet result, @Nullable SaveResultFetch<E> projection) {
            if (result.rows().size() != 1) {
                throw new ExecutionException("Expected one RETURNING row for batch input " + index);
            }
            Object value;
            try {
                value = result.rows().getFirst().get(0);
            } catch (IndexOutOfBoundsException ex) {
                throw new ExecutionException("Missing RETURNING ID column for batch input " + index, ex);
            }
            var input = (ImmutableSpi) entity;
            var idProp = input.__type().getIdProp();
            var id = GeneratedIds.requireValue(idProp, value);
            if (input.__isLoaded(idProp.getId()) && !id.equals(input.__get(idProp.getId()))) {
                throw new ExecutionException("Batched INSERT returned a different ID for its input");
            }
            return new BatchSaveResult.Item<>(original,
                    projection != null && !projection.returning().isEmpty()
                            ? projection.read(entity, result, projection.returning())
                            : InsertResult.finish(entity, id, null).getModifiedEntity());
        }
    }
}
