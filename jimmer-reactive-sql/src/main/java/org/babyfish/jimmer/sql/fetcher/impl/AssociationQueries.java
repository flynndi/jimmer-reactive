package org.babyfish.jimmer.sql.fetcher.impl;

import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.impl.ExpressionImplementor;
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
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;

import java.util.List;

/** Prepares independent association batches without opening a JDBC connection. */
public final class AssociationQueries {

    private final JSqlClientImplementor client;
    private final Field field;
    private final TableProxy<?> orderedTable;
    private final List<Order> orders;

    private AssociationQueries(JSqlClientImplementor client, Field field) {
        this.client = client;
        this.field = field;
        var order = field.getFilter() != null ? new AssociationQueryOrder(field) : null;
        orderedTable = order != null ? order.getTable() : null;
        orders = order != null ? order.orders() : List.of();
    }

    public static AssociationQueries forField(JSqlClientImplementor client, Field field) {
        if (field.getLimit() != Integer.MAX_VALUE || field.getOffset() != 0) {
            throw new UnsupportedOperationException("Reactive association paging is not supported");
        }
        return new AssociationQueries(client, field);
    }

    @SuppressWarnings("unchecked")
    public QueryPlan<?> prepare(List<Object> ids) {
        if (ids.isEmpty()) {
            throw new IllegalArgumentException("An association batch requires at least one ID");
        }
        var prop = field.getProp();
        MutableRootQueryImpl<Table<Object>> query = orderedTable != null ?
                new MutableRootQueryImpl<>(client, orderedTable, ExecutionPurpose.LOAD, FilterLevel.IGNORE_ALL) :
                new MutableRootQueryImpl<>(client, prop.getTargetType(), ExecutionPurpose.LOAD, FilterLevel.IGNORE_ALL);
        Table<Object> target = query.getTable();
        boolean children = prop.isReferenceList(TargetLevel.PERSISTENT);
        Expression<Object> key = children ?
                target.inverseGetAssociatedId(prop) :
                target.get(prop.getTargetType().getIdProp().getName());
        query.where(matches(key, ids));
        query.setOrderByPriority(MutableRootQueryImpl.ORDER_BY_PRIORITY_PROP_FILTER);
        query.orderBy(orders);
        query.setOrderByPriority(MutableRootQueryImpl.ORDER_BY_PRIORITY_GLOBAL_FILTER);
        query.applyDataLoaderGlobalFilters((TableImplementor<?>) query.getTableLikeImplementor());
        if (query.getAcceptedOrderByPriority() == MutableRootQueryImpl.ORDER_BY_PRIORITY_STATEMENT) {
            for (var item : prop.getOrderedItems()) {
                query.orderBy(new Order(target.get(item.getProp().getName()),
                        item.isDesc() ? OrderMode.DESC : OrderMode.ASC, item.getNullsOrder()));
            }
        }
        var selection = new FetcherSelectionImpl<>(
                target, FetchPath.of(null, prop), (Fetcher<Object>) field.getChildFetcher(true)
        );
        // With one source the grouping key is known without selecting another column.
        return children && ids.size() > 1 ?
                QueryPlan.prepare(query.select(key, selection)) :
                QueryPlan.prepare(query.select(selection));
    }

    private Predicate matches(Expression<Object> key, List<Object> ids) {
        if (ids.size() == 1) {
            return key.eq(ids.getFirst());
        }
        if (!client.getDialect().isAnyEqualityOfArraySupported()) {
            return key.in(ids);
        }
        // Keep separate parameters instead of binding a JDBC TypedList for PostgreSQL ANY.
        var type = ((ExpressionImplementor<Object>) key).getType();
        return key.expressionIn(ids.stream().map(id ->
                Expression.any().sql(type, "%v", ctx -> ctx.value(id))
        ).toList());
    }
}
