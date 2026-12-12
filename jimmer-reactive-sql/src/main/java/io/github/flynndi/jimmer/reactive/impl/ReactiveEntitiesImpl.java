package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveEntities;
import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import org.babyfish.jimmer.View;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.table.FetcherSelectionImpl;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.babyfish.jimmer.sql.runtime.Converters;
import org.babyfish.jimmer.sql.ast.impl.query.SingleResultMode;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.jspecify.annotations.Nullable;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class ReactiveEntitiesImpl implements ReactiveEntities {

    private final QueryExecution execution;

    ReactiveEntitiesImpl(QueryExecution execution) {
        this.execution = execution;
    }

    @Override
    public <E> CompletionStage<@Nullable E> findById(Class<E> type, Object id) {
        return one(type, null, id);
    }

    @Override
    public <E> CompletionStage<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return one(fetcher.getJavaClass(), fetcher, id);
    }

    @Override
    public <E> CompletionStage<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return load(type, null, ids, Function.identity());
    }

    @Override
    public <E> CompletionStage<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return load(fetcher.getJavaClass(), fetcher, ids, Function.identity());
    }

    @Override
    public <E> ReactiveBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities) {
        return ReactiveBatchEntitySaveCommandImpl.of(execution, entities);
    }

    @Override
    public <E> ReactiveSimpleEntitySaveCommand<E> saveCommand(E entity) {
        return ReactiveSimpleEntitySaveCommandImpl.of(execution, entity);
    }

    private <E> CompletionStage<@Nullable E> one(
            Class<E> type, @Nullable Fetcher<E> fetcher, Object id
    ) {
        if (id instanceof Iterable<?>) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("id cannot be collection, do you want to call 'findByIds'?")
            );
        }
        return load(type, fetcher, Collections.singleton(id), SingleResultMode.FIRST_OR_NULL::read);
    }

    private <E, R> CompletionStage<R> load(
            Class<E> type, @Nullable Fetcher<E> fetcher,
            Iterable<?> ids, Function<List<E>, R> finish
    ) {
        try {
            if (execution.binding() != null) {
                execution.binding().get();
            }
            Set<Object> uniqueIds = new LinkedHashSet<>();
            if (ids != null) {
                for (Object id : ids) {
                    if (id != null) {
                        uniqueIds.add(id);
                    }
                }
            }
            if (uniqueIds.isEmpty()) {
                return CompletableFuture.completedFuture(finish.apply(List.of()));
            }
            return execution.execute(idQuery(type, fetcher, uniqueIds, false), finish);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    <E> CompletionStage<E> forSaveCommandFetch(StatementExecution statements, Fetcher<E> fetcher, Object id) {
        return forSaveCommandFetch(statements, fetcher, Set.of(id)).thenApply(SingleResultMode.ONE::read);
    }

    <E> CompletionStage<List<E>> forSaveCommandFetch(StatementExecution statements, Fetcher<E> fetcher, Set<Object> ids) {
        var query = idQuery(fetcher.getJavaClass(), fetcher, ids, true);
        return execution.rowsFor(query).select(statements, QueryPlan.prepare(query));
    }

    @SuppressWarnings("unchecked")
    private <E> ConfigurableRootQuery<?, E> idQuery(Class<E> resultType, @Nullable Fetcher<E> fetcher, Set<Object> ids, boolean saveFetch) {
        DtoMetadata<?, E> view = View.class.isAssignableFrom(resultType) ?
                (DtoMetadata<?, E>) DtoMetadata.of((Class<? extends View<Object>>) resultType) : null;
        ImmutableType type = view != null ? view.getFetcher().getImmutableType() : ImmutableType.get(resultType);
        var idProp = type.getIdProp();
        Class<?> idClass = idProp.getElementClass();
        for (Object id : ids) {
            if (Converters.tryConvert(id, idClass) == null) {
                throw new IllegalArgumentException("The type of \"" + idProp + "\" must be \"" +
                        idClass.getName() + "\", but the actual type is \"" + id.getClass().getName() + "\"");
            }
        }
        var purpose = saveFetch ? ExecutionPurpose.command(QueryReason.FETCHER) : ExecutionPurpose.LOAD;
        var query = new MutableRootQueryImpl<Table<E>>(execution.client(), type, purpose, FilterLevel.DEFAULT, saveFetch);
        Table<E> table = query.getTable();
        Expression<Object> id = table.get(idProp.getName());
        query.where(ids.size() == 1 ? id.eq(ids.iterator().next()) : id.in(ids));
        return query.select(view != null ? new FetcherSelectionImpl<>(table, view) : table.fetch(fetcher));
    }
}
