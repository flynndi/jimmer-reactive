package org.babyfish.jimmer.sql.fetcher.impl;

import java.util.List;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.table.FetcherSelectionImpl;
import org.babyfish.jimmer.sql.ast.impl.table.TableImplementor;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.query.OrderMode;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.fetcher.FieldFilter;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

/** Prepares independent association batches without opening a JDBC connection. */
public final class AssociationQueries {

    private final ReactiveJSqlClientImplementor client;
    private final Field field;
    private final TableProxy<?> orderedTable;
    private final List<Order> orders;

    private AssociationQueries(ReactiveJSqlClientImplementor client, Field field) {
        this.client = client;
        this.field = field;
        var order = field.getFilter() != null && !field.getProp().getTargetType().isKotlinClass()
                ? new AssociationQueryOrder(field)
                : null;
        orderedTable = order != null ? order.getTable() : null;
        orders = order != null ? order.orders() : List.of();
    }

    public static AssociationQueries forField(ReactiveJSqlClientImplementor client, Field field) {
        if (field.getLimit() != Integer.MAX_VALUE || field.getOffset() != 0) {
            throw new UnsupportedOperationException("Reactive association paging is not supported");
        }
        return new AssociationQueries(client, field);
    }

    public QueryPlan<?> prepare(List<Object> ids) {
        return prepare(ids, !field.getProp().isReferenceList(TargetLevel.PERSISTENT));
    }

    @SuppressWarnings("unchecked")
    public QueryPlan<?> prepare(List<Object> ids, boolean byTargetId) {
        if (ids.isEmpty()) {
            throw new IllegalArgumentException("An association batch requires at least one ID");
        }
        var prop = field.getProp();
        var query = createBatchQuery(ids);
        Table<Object> target = query.getTable();
        Expression<Object> key = byTargetId ? target.get(prop.getTargetType().getIdProp().getName())
                : target.inverseGetAssociatedId(prop);
        query.where(!byTargetId && ids.size() == 1 ? key.eq(ids.getFirst()) : key.in(ids));
        query.setOrderByPriority(MutableRootQueryImpl.ORDER_BY_PRIORITY_GLOBAL_FILTER);
        // Apply target filters to the bound root, including when field ordering uses a TableProxy.
        query.applyDataLoaderGlobalFilters((TableImplementor<?>) query.getTableLikeImplementor());
        applyDefaultOrder(query, target, prop);
        // An implicit collection behind @IdView has no child Fetcher. Use Jimmer's ID-only default.
        Fetcher<?> child = field.getChildFetcher(true);
        if (child == null)
            child = new FetcherImpl<>(prop.getTargetType().getJavaClass());
        var selection = new FetcherSelectionImpl<>(target, FetchPath.of(null, prop), (Fetcher<Object>) child);
        // With one source the grouping key is known without selecting another column.
        return !byTargetId && ids.size() > 1 ? QueryPlan.prepare(query.select(key, selection))
                : QueryPlan.prepare(query.select(selection));
    }

    @SuppressWarnings("unchecked")
    MutableRootQueryImpl<Table<Object>> createBatchQuery(List<Object> ids) {
        MutableRootQueryImpl<Table<Object>> query = orderedTable != null
                ? new MutableRootQueryImpl<>(client, orderedTable, ExecutionPurpose.LOAD, FilterLevel.IGNORE_ALL)
                : new MutableRootQueryImpl<>(client, field.getProp().getTargetType(), ExecutionPurpose.LOAD,
                        FilterLevel.IGNORE_ALL);
        query.setOrderByPriority(MutableRootQueryImpl.ORDER_BY_PRIORITY_PROP_FILTER);
        if (orderedTable != null) {
            query.orderBy(orders);
        } else if (field.getFilter() != null) {
            // The Kotlin DSL builds expressions against the batch's bound table and query.
            var filter = (FieldFilter<Table<Object>>) field.getFilter();
            filter.apply(FieldFilterArgsImpl.of(query, query.getTable(), ids));
            if (!query.getPredicates().isEmpty()) {
                throw new UnsupportedOperationException("Reactive field filters only support orderBy");
            }
        }
        return query;
    }

    private static void applyDefaultOrder(MutableRootQueryImpl<?> query, Table<?> target, ImmutableProp prop) {
        if (query.getAcceptedOrderByPriority() > MutableRootQueryImpl.ORDER_BY_PRIORITY_STATEMENT || prop.isRemote()) {
            return;
        }
        for (var item : prop.getOrderedItems()) {
            var mode = item.isDesc() ? OrderMode.DESC : OrderMode.ASC;
            query.orderBy(new Order(target.get(item.getProp().getName()), mode, item.getNullsOrder()));
        }
    }
}
