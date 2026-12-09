package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.query.MutableQuery;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.runtime.TupleMapper;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

public interface ReactiveMutableRootQuery<T extends TableProxy<?>> extends MutableQuery, ReactiveRootSelectable {

    @Override
    ReactiveMutableRootQuery<T> where(Predicate... predicates);

    @Override
    @Deprecated
    default ReactiveMutableRootQuery<T> whereIf(boolean condition, Predicate predicate) {
        MutableQuery.super.whereIf(condition, predicate);
        return this;
    }

    @Override
    default ReactiveMutableRootQuery<T> whereIf(boolean condition, Supplier<Predicate> block) {
        MutableQuery.super.whereIf(condition, block);
        return this;
    }

    @Override
    ReactiveMutableRootQuery<T> orderBy(Order... orders);

    @Override
    ReactiveMutableRootQuery<T> orderBy(Expression<?>... expressions);

    @Override
    ReactiveMutableRootQuery<T> orderBy(List<Order> orders);

    @Override
    default ReactiveMutableRootQuery<T> orderByIf(boolean condition, Order... orders) {
        MutableQuery.super.orderByIf(condition, orders);
        return this;
    }

    @Override
    default ReactiveMutableRootQuery<T> orderByIf(boolean condition, Expression<?>... expressions) {
        MutableQuery.super.orderByIf(condition, expressions);
        return this;
    }

    @Override
    default ReactiveMutableRootQuery<T> orderByIf(boolean condition, List<Order> orders) {
        MutableQuery.super.orderByIf(condition, orders);
        return this;
    }

    @Override
    default ReactiveMutableRootQuery<T> orderByIf(boolean condition, Supplier<List<Order>> block) {
        MutableQuery.super.orderByIf(condition, block);
        return this;
    }

    @Override
    ReactiveMutableRootQuery<T> groupBy(Expression<?>... expressions);

    @Override
    ReactiveMutableRootQuery<T> having(Predicate... predicates);

    CompletionStage<Boolean> exists();

    <R> ReactiveConfigurableRootQuery<R> select(TupleMapper<R> mapper);
}
