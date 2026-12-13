package io.github.flynndi.jimmer.reactive.impl;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.impl.mutation.SaveShapeMatcher;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.value.PropertyGetter;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.Reader;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

/** Materialize the requested save result while the write connection is still borrowed. */
record SaveResultFetch<E>(QueryExecution execution, Fetcher<E> fetcher, ReactiveSaveOptions options,
        List<PropertyGetter> returning) {

    static <E> @Nullable SaveResultFetch<E> of(
            QueryExecution execution, ReactiveSaveOptions options, ImmutableType type, @Nullable Fetcher<E> fetcher) {
        if (fetcher == null)
            return null;
        if (fetcher.getImmutableType() != type) {
            throw new IllegalArgumentException("The save Fetcher must match the entity type");
        }
        return new SaveResultFetch<>(execution, fetcher, options, columns(execution, options, fetcher));
    }

    private static List<PropertyGetter> columns(
            QueryExecution execution, ReactiveSaveOptions options, Fetcher<?> fetcher) {
        var client = execution.client();
        var dialect = client.getDialect();
        if (!options.saveReturningEnabled() || fetcher.getImmutableType().getInheritanceInfo() != null) {
            return List.of();
        }
        boolean supported = switch (options.mode()) {
            case INSERT_ONLY -> dialect.isInsertReturningSupported();
            case UPDATE_ONLY -> dialect.isUpdateReturningSupported();
            default -> dialect.isUpsertReturningSupported() && dialect.isUpdateReturningSupported() &&
                    dialect.isInsertReturningSupported();
        };
        if (!supported)
            return List.of();
        boolean defaultsOnly = options.mode() == SaveMode.INSERT_ONLY && !options.saveResultReadsAllProperties();
        var columns = new ArrayList<PropertyGetter>();
        for (var prop : SaveShapeMatcher.returningProps(fetcher, defaultsOnly)) {
            if (prop.isId())
                continue;
            var getters = PropertyGetter.propertyGetters(client, prop);
            if (getters.size() != 1)
                return List.of();
            columns.add(getters.getFirst());
        }
        return List.copyOf(columns);
    }

    // Adapt SaveReturningExecutor's property readers to one buffered row. Known inputs
    // stay on the draft and SaveShapeMatcher trims it to the requested Fetcher later.
    E read(E input, ReactiveResultSet rows, List<PropertyGetter> columns) {
        var client = execution.client();
        try (var rs = MemoryResultSet.open(rows, client.getZoneId())) {
            return Internal.usingSqlDraftContext(ctx -> {
                if (!rs.next())
                    throw new SQLException("Missing RETURNING row");
                DraftSpi draft = ctx.toDraftObject(input);
                var reader = new Reader.Context(ctx, client);
                var id = draft.__type().getIdProp();
                draft.__set(id.getId(), client.getReader(id).read(rs, reader));
                for (var column : columns) {
                    var prop = column.prop();
                    draft.__set(prop.getId(), client.getReader(prop).read(rs, reader));
                }
                return ctx.resolveObject(input);
            });
        } catch (SQLException ex) {
            throw new ExecutionException("Cannot read save RETURNING columns", ex);
        }
    }

    SaveResultFetch {
        var query = new MutableRootQueryImpl<Table<E>>(execution.client(), fetcher.getImmutableType(),
                ExecutionPurpose.command(QueryReason.FETCHER), FilterLevel.DEFAULT, true);
        // Reject unsupported Fetcher shapes before a write can be auto-committed.
        Table<E> table = query.getTable();
        execution.rowsFor(query.select(table.fetch(fetcher)));
    }

    CompletionStage<SimpleSaveResult<E>> finish(StatementExecution statements, SimpleSaveResult<E> result) {
        E modified = result.getModifiedEntity();
        var spi = (ImmutableSpi) modified;
        if (!result.isAccepted() || !spi.__isLoaded(spi.__type().getIdProp().getId())) {
            return CompletableFuture.completedFuture(result);
        }
        boolean refresh = options.saveResultReadsAllProperties() &&
                (returning.isEmpty() || result.getAffectedRowCount(fetcher.getJavaClass()) == 0);
        E trimmed = !refresh && spi.__type().getLogicalDeletedInfo() == null
                ? SaveShapeMatcher.project(modified, fetcher, this::isAssociationComplete)
                : null;
        CompletionStage<E> projected;
        if (trimmed != null) {
            projected = CompletableFuture.completedFuture(trimmed);
        } else {
            Object id = spi.__get(spi.__type().getIdProp().getId());
            projected = new ReactiveEntitiesImpl(execution).forSaveCommandFetch(statements, fetcher, id);
        }
        return projected.thenApply(entity -> new SimpleSaveResult<>(result.getAffectedRowCountMap(),
                result.getOriginalEntity(), entity, result.isAccepted()));
    }

    CompletionStage<BatchSaveResult<E>> finish(StatementExecution statements, BatchSaveResult<E> result) {
        var items = new ArrayList<>(result.getItems());
        var ids = new LinkedHashSet<>();
        var pending = new ArrayList<Integer>();
        var idProp = fetcher.getImmutableType().getIdProp().getId();
        boolean refresh = options.saveResultReadsAllProperties() && returning.isEmpty();
        for (int i = 0; i < items.size(); i++) {
            var item = items.get(i);
            if (!item.isAccepted())
                continue;
            E modified = item.getModifiedEntity();
            E trimmed = refresh ? null : SaveShapeMatcher.project(modified, fetcher, this::isAssociationComplete);
            if (trimmed != null) {
                items.set(i, new BatchSaveResult.Item<>(item.getOriginalEntity(), trimmed));
            } else {
                ids.add(((ImmutableSpi) modified).__get(idProp));
                pending.add(i);
            }
        }
        if (ids.isEmpty()) {
            return CompletableFuture.completedFuture(new BatchSaveResult<>(result.getAffectedRowCountMap(), items));
        }
        // Batch read-back must retain input order, including rejected rows.
        return new ReactiveEntitiesImpl(execution).forSaveCommandFetch(statements, fetcher, ids).thenApply(rows -> {
            var byId = new HashMap<Object, E>();
            for (var row : rows)
                byId.put(((ImmutableSpi) row).__get(idProp), row);
            for (int index : pending) {
                var item = items.get(index);
                var row = byId.get(((ImmutableSpi) item.getModifiedEntity()).__get(idProp));
                if (row == null)
                    throw new ExecutionException("Missing batch save result");
                items.set(index, new BatchSaveResult.Item<>(item.getOriginalEntity(), row));
            }
            return new BatchSaveResult<>(result.getAffectedRowCountMap(), items);
        });
    }

    private boolean isAssociationComplete(Field field) {
        var prop = field.getProp();
        if (field.getFilter() != null || field.getRecursionStrategy() != null ||
                execution.client().getFilters().getTargetFilter(prop) != null) {
            return false;
        }
        return !prop.isReferenceList(TargetLevel.ENTITY) ||
                options.associatedMode() == AssociatedSaveMode.REPLACE && prop.getMappedBy() != null &&
                        ChildSaves.dissociation(execution.client(), prop) != DissociateAction.LAX
                        && prop.getOrderedItems().isEmpty() &&
                        field.getLimit() == Integer.MAX_VALUE && field.getOffset() == 0;
    }
}
