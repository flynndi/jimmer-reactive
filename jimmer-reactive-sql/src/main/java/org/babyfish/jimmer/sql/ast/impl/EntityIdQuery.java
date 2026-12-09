package org.babyfish.jimmer.sql.ast.impl;

import org.babyfish.jimmer.View;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.table.FetcherSelectionImpl;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.runtime.Converters;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

/** Shared ID predicate and projection for entity, Fetcher and View lookups. */
public final class EntityIdQuery<E> {

    final Set<Object> ids;
    final ImmutableType type;
    final @Nullable DtoMetadata<?, E> view;
    private final @Nullable Fetcher<E> entityFetcher;

    @SuppressWarnings("unchecked")
    private EntityIdQuery(Class<E> resultType, @Nullable Fetcher<E> entityFetcher, Set<Object> ids) {
        this.ids = ids;
        this.entityFetcher = entityFetcher;
        this.view = View.class.isAssignableFrom(resultType) ?
                (DtoMetadata<?, E>) DtoMetadata.of((Class<? extends View<Object>>) resultType) : null;
        this.type = view != null ? view.getFetcher().getImmutableType() : ImmutableType.get(resultType);
        var idProp = type.getIdProp();
        Class<?> idClass = idProp.getElementClass();
        for (Object id : ids) {
            if (Converters.tryConvert(id, idClass) == null) {
                throw new IllegalArgumentException("The type of \"" + idProp + "\" must be \"" +
                        idClass.getName() + "\", but the actual type is \"" + id.getClass().getName() + "\"");
            }
        }
    }

    public static Set<?> singleton(Object id) {
        if (id instanceof Iterable<?>) {
            throw new IllegalArgumentException("id cannot be collection, do you want to call 'findByIds'?");
        }
        return Collections.singleton(id);
    }

    /** Returns null when the input contains no non-null IDs. */
    public static <E> @Nullable EntityIdQuery<E> prepare(
            Class<E> resultType, @Nullable Fetcher<E> fetcher, @Nullable Iterable<?> values
    ) {
        Set<Object> ids = new LinkedHashSet<>();
        if (values != null) {
            for (Object value : values) {
                if (value != null) {
                    ids.add(value);
                }
            }
        }
        return ids.isEmpty() ? null : new EntityIdQuery<>(resultType, fetcher, ids);
    }

    @Nullable Fetcher<?> fetcher() {
        return view != null ? view.getFetcher() : entityFetcher;
    }

    public ConfigurableRootQuery<?, E> query(
            JSqlClientImplementor client, ExecutionPurpose purpose, boolean rootUserFiltersIgnored
    ) {
        var query = new MutableRootQueryImpl<Table<E>>(
                client, type, purpose, FilterLevel.DEFAULT, rootUserFiltersIgnored
        );
        Table<E> table = query.getTable();
        Expression<Object> id = table.get(type.getIdProp().getName());
        query.where(ids.size() == 1 ? id.eq(ids.iterator().next()) : id.in(ids));
        return query.select(view != null ? new FetcherSelectionImpl<>(table, view) : table.fetch(entityFetcher));
    }
}
