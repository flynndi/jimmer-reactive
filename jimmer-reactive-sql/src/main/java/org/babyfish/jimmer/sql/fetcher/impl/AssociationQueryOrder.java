package org.babyfish.jimmer.sql.fetcher.impl;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.impl.table.TableProxies;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.query.Sortable;
import org.babyfish.jimmer.sql.ast.table.AssociationTable;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.ast.table.TableEx;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.fetcher.FieldFilter;
import org.babyfish.jimmer.sql.fetcher.FieldFilterArgs;

/** Capture ordering once, before the root query borrows a connection or any batch keys exist. */
final class AssociationQueryOrder implements FieldFilterArgs<Table<?>> {

    private final TableProxy<?> table;
    private final List<Order> orders = new ArrayList<>();

    @SuppressWarnings("unchecked")
    AssociationQueryOrder(Field field) {
        table = TableProxies.fluent(field.getProp().getTargetType().getJavaClass());
        ((FieldFilter<Table<?>>) field.getFilter()).apply(this);
    }

    @Override
    public TableProxy<?> getTable() {
        return table;
    }

    List<Order> orders() {
        return List.copyOf(orders);
    }

    @Override
    public Sortable orderBy(Expression<?>... expressions) {
        for (var expression : expressions) {
            if (expression != null) {
                orders.add(expression.asc());
            }
        }
        return this;
    }

    @Override
    public Sortable orderBy(Order... orders) {
        return orderBy(Arrays.asList(orders));
    }

    @Override
    public Sortable orderBy(List<Order> items) {
        for (var order : items) {
            if (order != null) {
                orders.add(order);
            }
        }
        return this;
    }

    @Override
    public <K> K getKey() {
        throw unsupported();
    }

    @Override
    public <K> Collection<K> getKeys() {
        throw unsupported();
    }

    @Override
    public Sortable where(Predicate... predicates) {
        throw unsupported();
    }

    @Override
    public MutableSubQuery createSubQuery(TableProxy<?> table) {
        throw unsupported();
    }

    @Override
    public <S, ST extends TableEx<S>, T, TT extends TableEx<T>> MutableSubQuery createAssociationSubQuery(
            AssociationTable<S, ST, T, TT> table) {
        throw unsupported();
    }

    private static UnsupportedOperationException unsupported() {
        return new UnsupportedOperationException("Reactive field filters only support orderBy");
    }
}
