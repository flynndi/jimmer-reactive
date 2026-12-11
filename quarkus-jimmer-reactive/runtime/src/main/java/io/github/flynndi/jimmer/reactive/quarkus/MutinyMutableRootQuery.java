package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveMutableRootQuery;
import io.smallrye.mutiny.Uni;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.query.MutableQuery;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.runtime.TupleMapper;

import java.util.List;
import java.util.function.Supplier;

public final class MutinyMutableRootQuery<T extends TableProxy<?>> extends MutinyRootSelectable implements MutableQuery {

    private final ReactiveMutableRootQuery<T> query;

    MutinyMutableRootQuery(ReactiveMutableRootQuery<T> query) {
        super(query);
        this.query = query;
    }

    @Override
    public MutinyMutableRootQuery<T> where(Predicate... predicates) {
        query.where(predicates);
        return this;
    }

    @Override
    @Deprecated
    public MutinyMutableRootQuery<T> whereIf(boolean condition, Predicate predicate) {
        MutableQuery.super.whereIf(condition, predicate);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> whereIf(boolean condition, Supplier<Predicate> block) {
        MutableQuery.super.whereIf(condition, block);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> orderBy(Order... orders) {
        query.orderBy(orders);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> orderBy(Expression<?>... expressions) {
        query.orderBy(expressions);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> orderBy(List<Order> orders) {
        query.orderBy(orders);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> orderByIf(boolean condition, Order... orders) {
        MutableQuery.super.orderByIf(condition, orders);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> orderByIf(boolean condition, Expression<?>... expressions) {
        MutableQuery.super.orderByIf(condition, expressions);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> orderByIf(boolean condition, List<Order> orders) {
        MutableQuery.super.orderByIf(condition, orders);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> orderByIf(boolean condition, Supplier<List<Order>> block) {
        MutableQuery.super.orderByIf(condition, block);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> groupBy(Expression<?>... expressions) {
        query.groupBy(expressions);
        return this;
    }

    @Override
    public MutinyMutableRootQuery<T> having(Predicate... predicates) {
        query.having(predicates);
        return this;
    }

    public Uni<Boolean> exists() {
        return Uni.createFrom().completionStage(query::exists);
    }

    public <R> MutinyConfigurableRootQuery<R> select(TupleMapper<R> mapper) {
        return new MutinyConfigurableRootQuery<>(query.select(mapper));
    }
}
