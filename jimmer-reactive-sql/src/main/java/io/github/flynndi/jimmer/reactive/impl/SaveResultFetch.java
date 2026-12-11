package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.impl.mutation.SaveShapeMatcher;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Materialize the requested save result while the write connection is still borrowed. */
record SaveResultFetch<E>(QueryExecution execution, Fetcher<E> fetcher, AssociatedSaveMode associatedMode) {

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
        E trimmed = spi.__type().getLogicalDeletedInfo() == null ?
                SaveShapeMatcher.project(modified, fetcher, this::isAssociationComplete) : null;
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

    private boolean isAssociationComplete(Field field) {
        var prop = field.getProp();
        if (field.getFilter() != null || field.getRecursionStrategy() != null ||
                execution.client().getFilters().getTargetFilter(prop) != null) {
            return false;
        }
        return !prop.isReferenceList(TargetLevel.ENTITY) ||
                associatedMode == AssociatedSaveMode.REPLACE && prop.getMappedBy() != null &&
                        ChildSaves.dissociation(execution.client(), prop) != DissociateAction.LAX && prop.getOrderedItems().isEmpty() &&
                        field.getLimit() == Integer.MAX_VALUE && field.getOffset() == 0;
    }
}
