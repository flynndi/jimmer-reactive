package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.runtime.TupleMapper;

import io.github.flynndi.jimmer.reactive.*;

final class ReactiveMutableRootQueryImpl<T extends TableLike<?>> extends ReactiveRootSelectableImpl<T>
        implements ReactiveMutableRootQuery<T> {

    ReactiveMutableRootQueryImpl(QueryExecution execution, MutableRootQuery<T> query) {
        super(execution, query);
    }

    @Override
    public ReactiveMutableRootQueryImpl<T> where(Predicate... predicates) {
        query.where(predicates);
        return this;
    }

    @Override
    public ReactiveMutableRootQueryImpl<T> orderBy(Order... orders) {
        query.orderBy(orders);
        return this;
    }

    @Override
    public ReactiveMutableRootQueryImpl<T> orderBy(Expression<?>... expressions) {
        query.orderBy(expressions);
        return this;
    }

    @Override
    public ReactiveMutableRootQueryImpl<T> orderBy(List<Order> orders) {
        query.orderBy(orders);
        return this;
    }

    @Override
    public ReactiveMutableRootQueryImpl<T> groupBy(Expression<?>... expressions) {
        query.groupBy(expressions);
        return this;
    }

    @Override
    public ReactiveMutableRootQueryImpl<T> having(Predicate... predicates) {
        query.having(predicates);
        return this;
    }

    @Override
    public CompletionStage<Boolean> exists() {
        return exists(execution);
    }

    CompletionStage<Boolean> exists(QueryExecution execution) {
        return execution.exists(query.select(Expression.constant(1)));
    }

    @Override
    public <R> ReactiveConfigurableRootQuery<R> select(TupleMapper<R> mapper) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(mapper));
    }
}
