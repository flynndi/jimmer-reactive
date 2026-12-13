package io.github.flynndi.jimmer.reactive.impl;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import org.babyfish.jimmer.View;
import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.impl.ExampleImpl;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.query.SingleResultMode;
import org.babyfish.jimmer.sql.ast.impl.table.FetcherSelectionImpl;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.query.Example;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;
import org.babyfish.jimmer.sql.runtime.Converters;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveBatchEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.ReactiveDeleteCommand;
import io.github.flynndi.jimmer.reactive.ReactiveEntities;
import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;

final class ReactiveEntitiesImpl implements ReactiveEntities {

    final QueryExecution execution;
    private final boolean forUpdate;

    ReactiveEntitiesImpl(QueryExecution execution) {
        this(execution, false);
    }

    private ReactiveEntitiesImpl(QueryExecution execution, boolean forUpdate) {
        this.execution = execution;
        this.forUpdate = forUpdate;
    }

    ReactiveEntities withExecution(QueryExecution execution) {
        return new ReactiveEntitiesImpl(execution, forUpdate);
    }

    @Override
    public ReactiveEntities forUpdate() {
        return forUpdate ? this : new ReactiveEntitiesImpl(execution, true);
    }

    @Override
    public <E> CompletionStage<@Nullable E> findById(Class<E> type, Object id) {
        return one(type, null, id, SingleResultMode.FIRST_OR_NULL);
    }

    @Override
    public <E> CompletionStage<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return one(fetcher.getJavaClass(), fetcher, id, SingleResultMode.FIRST_OR_NULL);
    }

    @Override
    public <E> CompletionStage<E> findOneById(Class<E> type, Object id) {
        return one(type, null, id, SingleResultMode.FIRST);
    }

    @Override
    public <E> CompletionStage<E> findOneById(Fetcher<E> fetcher, Object id) {
        return one(fetcher.getJavaClass(), fetcher, id, SingleResultMode.FIRST);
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
    public <ID, E> CompletionStage<Map<ID, E>> findMapByIds(Class<E> type, Iterable<ID> ids) {
        return load(type, null, ids, ReactiveEntitiesImpl::byId);
    }

    @Override
    public <ID, E> CompletionStage<Map<ID, E>> findMapByIds(Fetcher<E> fetcher, Iterable<ID> ids) {
        return load(fetcher.getJavaClass(), fetcher, ids, ReactiveEntitiesImpl::byId);
    }

    @SuppressWarnings("unchecked")
    private static <ID, E> Map<ID, E> byId(List<E> rows) {
        Map<ID, E> map = LinkedHashMap.newLinkedHashMap(rows.size());
        for (E row : rows) {
            // A View may expose a converted ID (for example a String instead of a Long).
            var entity = (ImmutableSpi) (row instanceof View<?> view ? view.toEntity() : row);
            map.put((ID) Ids.idOf(entity), row);
        }
        return map;
    }

    @Override
    public <E> CompletionStage<List<E>> findAll(Class<E> type) {
        return find(type, null, null);
    }

    @Override
    public <E> CompletionStage<List<E>> findAll(Class<E> type, TypedProp.Scalar<?, ?>... sortedProps) {
        return find(type, null, null, sortedProps);
    }

    @Override
    public <E> CompletionStage<List<E>> findAll(Fetcher<E> fetcher, TypedProp.Scalar<?, ?>... sortedProps) {
        return find(fetcher.getJavaClass(), fetcher, null, sortedProps);
    }

    @Override
    public <E> CompletionStage<List<E>> findByExample(Example<E> example, TypedProp.Scalar<?, ?>... sortedProps) {
        return find(null, null, example, sortedProps);
    }

    @Override
    public <E> CompletionStage<List<E>> findByExample(
            Example<E> example, Fetcher<E> fetcher, TypedProp.Scalar<?, ?>... sortedProps) {
        return find(null, fetcher, example, sortedProps);
    }

    @Override
    public <E, V extends View<E>> CompletionStage<List<V>> findExample(
            Class<V> viewType, Example<E> example, TypedProp.Scalar<?, ?>... sortedProps) {
        if (example == null)
            return CompletableFuture.failedFuture(new NullPointerException("example"));
        return find(viewType, null, example, sortedProps);
    }

    @Override
    public <E> ReactiveBatchEntitySaveCommand<E> saveEntitiesCommand(Iterable<E> entities) {
        return ReactiveBatchEntitySaveCommandImpl.of(execution, entities);
    }

    @Override
    public <E> ReactiveSimpleEntitySaveCommand<E> saveCommand(E entity) {
        return ReactiveSimpleEntitySaveCommandImpl.of(execution, entity);
    }

    @Override
    public ReactiveDeleteCommand deleteCommand(Class<?> type, Object id) {
        if (id instanceof Iterable<?>) {
            throw new IllegalArgumentException("Use deleteAllCommand for multiple IDs");
        }
        return deleteAllCommand(type, Collections.singleton(id));
    }

    @Override
    public ReactiveDeleteCommand deleteAllCommand(Class<?> type, Iterable<?> ids) {
        var view = viewOf(type);
        var entityType = view != null ? view.getFetcher().getImmutableType() : ImmutableType.get(type);
        if (!entityType.isEntity()) {
            throw new IllegalArgumentException("Expected an entity type for deletion: " + entityType);
        }
        var unique = new LinkedHashSet<Object>();
        for (Object id : ids) {
            unique.add(convertId(entityType, id, "id"));
        }
        return new ReactiveDeleteCommandImpl(execution, entityType, List.copyOf(unique));
    }

    static Object convertId(ImmutableType type, Object id, String argument) {
        var expected = type.getIdProp().getElementClass();
        if (Classes.boxTypeOf(expected).isInstance(id))
            return id;
        // A narrowing conversion must never change the entity or association targeted by a write.
        if (id instanceof Number && Converters.tryConvert(id, expected) instanceof Number converted &&
                new BigDecimal(id.toString()).compareTo(new BigDecimal(converted.toString())) == 0) {
            return converted;
        }
        throw new IllegalArgumentException(argument + " must match " + type + " ID type " + expected.getName());
    }

    private <E> CompletionStage<E> one(
            Class<E> type, @Nullable Fetcher<E> fetcher, Object id, SingleResultMode mode) {
        if (id instanceof Iterable<?>) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("id cannot be collection, do you want to call 'findByIds'?"));
        }
        return load(type, fetcher, Collections.singleton(id), mode::read);
    }

    private <E, R> CompletionStage<R> load(
            Class<E> type, @Nullable Fetcher<E> fetcher,
            Iterable<?> ids, Function<List<E>, R> finish) {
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
            var query = idQuery(type, fetcher, uniqueIds, false);
            var client = execution.client();
            if (forUpdate || execution.binding() != null || client.getCaches().isEmpty()) {
                return execution.execute(query, finish);
            }
            var view = viewOf(type);
            var entityType = view != null ? view.getFetcher().getImmutableType() : ImmutableType.get(type);
            var idClass = Classes.boxTypeOf(entityType.getIdProp().getElementClass());
            if (client.getCaches().getObjectCache(entityType) == null || !uniqueIds.stream().allMatch(idClass::isInstance)) {
                return execution.execute(query, finish);
            }
            var plan = QueryPlan.prepare(query);
            var scope = ReactiveCacheLoader.objectScope(client, entityType);
            var rows = execution.rowsFor(query);
            return execution.onQueryConnection(null, query, statements -> {
                if (!execution.canCache(query, statements))
                    return rows.select(statements, plan).thenApply(finish);
                ReactiveCacheLoader.checkScope(scope, ReactiveCacheLoader.objectScope(client, entityType));
                var cached = rows.forRead(true);
                return cached
                        .byIds(statements, plan, entityType, uniqueIds,
                                missing -> QueryPlan.prepare(idQuery(type, fetcher, new LinkedHashSet<>(missing), false)))
                        .thenApply(values -> finish.apply(QueryRows.finish(plan, values)));
            });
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
    private static <E> @Nullable DtoMetadata<?, E> viewOf(Class<E> resultType) {
        return View.class.isAssignableFrom(resultType)
                ? (DtoMetadata<?, E>) DtoMetadata.of((Class<? extends View<Object>>) resultType)
                : null;
    }

    private <E> ConfigurableRootQuery<?, E> idQuery(
            Class<E> resultType, @Nullable Fetcher<E> fetcher, Set<Object> ids, boolean saveFetch) {
        var view = viewOf(resultType);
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
        var selected = select(query, fetcher, view);
        return forUpdate && !saveFetch ? selected.forUpdate(true) : selected;
    }

    private <E> CompletionStage<List<E>> find(
            @Nullable Class<E> resultType, @Nullable Fetcher<E> fetcher,
            @Nullable Example<?> example, TypedProp.Scalar<?, ?>... sortedProps) {
        try {
            var probe = (ExampleImpl<?>) example;
            var view = resultType != null ? viewOf(resultType) : null;
            ImmutableType type;
            if (resultType == null) {
                type = Objects.requireNonNull(probe, "example").type();
            } else {
                type = view != null ? view.getFetcher().getImmutableType() : ImmutableType.get(resultType);
            }
            if (fetcher != null && fetcher.getImmutableType() != type) {
                throw new IllegalArgumentException("Fetcher type " + fetcher.getImmutableType() +
                        " does not match the query root type " + type);
            }
            if (probe != null && probe.type() != type) {
                throw new IllegalArgumentException("Example type " + probe.type() +
                        " does not match the query root type " + type);
            }
            var query = new MutableRootQueryImpl<Table<E>>(
                    execution.client(), type, ExecutionPurpose.QUERY, FilterLevel.DEFAULT);
            Table<E> table = query.getTable();
            if (probe != null) {
                query.where(probe.toPredicate(table));
            }
            for (var sorted : sortedProps) {
                query.orderBy(order(table, sorted));
            }
            return execution.execute(select(query, fetcher, view));
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    private static Order order(Table<?> table, TypedProp.Scalar<?, ?> sorted) {
        var prop = sorted.unwrap();
        var type = table.getImmutableType();
        if (!prop.getDeclaringType().isAssignableFrom(type)) {
            throw new IllegalArgumentException("The sorted field " + prop +
                    " does not belong to " + type + " or its super types");
        }
        var expr = table.get(prop.getName());
        Order order = sorted.isDesc() ? expr.desc() : expr.asc();
        if (sorted.isNullsFirst())
            return order.nullsFirst();
        if (sorted.isNullsLast())
            return order.nullsLast();
        return order;
    }

    private static <E> ConfigurableRootQuery<?, E> select(
            MutableRootQueryImpl<Table<E>> query, @Nullable Fetcher<E> fetcher, @Nullable DtoMetadata<?, E> view) {
        Table<E> table = query.getTable();
        return query.select(view != null ? new FetcherSelectionImpl<>(table, view) : table.fetch(fetcher));
    }
}
