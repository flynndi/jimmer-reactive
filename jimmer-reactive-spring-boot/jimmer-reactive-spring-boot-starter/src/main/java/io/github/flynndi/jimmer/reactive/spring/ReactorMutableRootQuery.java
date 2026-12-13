package io.github.flynndi.jimmer.reactive.spring;

import java.util.List;
import java.util.function.Supplier;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.query.MutableQuery;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.runtime.TupleMapper;

import io.github.flynndi.jimmer.reactive.ReactiveMutableRootQuery;
import reactor.core.publisher.Mono;

public final class ReactorMutableRootQuery<T extends TableLike<?>> extends ReactorRootSelectable implements MutableQuery {

    private final ReactiveMutableRootQuery<T> query;

    ReactorMutableRootQuery(ReactorJSqlClient owner, ReactiveMutableRootQuery<T> query) {
        super(owner, query);
        this.query = query;
    }

    @Override
    public ReactorMutableRootQuery<T> where(Predicate... predicates) {
        query.where(predicates);
        return this;
    }

    @Override
    @Deprecated
    public ReactorMutableRootQuery<T> whereIf(boolean condition, Predicate predicate) {
        MutableQuery.super.whereIf(condition, predicate);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> whereIf(boolean condition, Supplier<Predicate> block) {
        MutableQuery.super.whereIf(condition, block);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> orderBy(Order... orders) {
        query.orderBy(orders);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> orderBy(Expression<?>... expressions) {
        query.orderBy(expressions);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> orderBy(List<Order> orders) {
        query.orderBy(orders);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> orderByIf(boolean condition, Order... orders) {
        MutableQuery.super.orderByIf(condition, orders);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> orderByIf(boolean condition, Expression<?>... expressions) {
        MutableQuery.super.orderByIf(condition, expressions);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> orderByIf(boolean condition, List<Order> orders) {
        MutableQuery.super.orderByIf(condition, orders);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> orderByIf(boolean condition, Supplier<List<Order>> block) {
        MutableQuery.super.orderByIf(condition, block);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> groupBy(Expression<?>... expressions) {
        query.groupBy(expressions);
        return this;
    }

    @Override
    public ReactorMutableRootQuery<T> having(Predicate... predicates) {
        query.having(predicates);
        return this;
    }

    public Mono<Boolean> exists() {
        return owner.submit(scope -> scope.exists(query));
    }

    public <R> ReactorConfigurableRootQuery<R> select(TupleMapper<R> mapper) {
        return new ReactorConfigurableRootQuery<>(owner, query.select(mapper));
    }
}
