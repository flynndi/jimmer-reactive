package io.github.flynndi.jimmer.reactive.spring;

import java.util.function.Supplier;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.query.Filterable;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveMutableUpdate;
import reactor.core.publisher.Mono;

public final class ReactorMutableUpdate<T extends Table<?>> implements Filterable, ReactorExecutable<Integer> {

    private final ReactorJSqlClient owner;
    private final ReactiveMutableUpdate<T> delegate;

    ReactorMutableUpdate(ReactorJSqlClient owner, ReactiveMutableUpdate<T> delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public T getTable() {
        return delegate.getTable();
    }

    public <X> ReactorMutableUpdate<T> set(PropExpression<X> path, @Nullable X value) {
        delegate.set(path, value);
        return this;
    }

    public <X> ReactorMutableUpdate<T> set(PropExpression<X> path, Expression<X> value) {
        delegate.set(path, value);
        return this;
    }

    @Override
    public ReactorMutableUpdate<T> where(Predicate... predicates) {
        delegate.where(predicates);
        return this;
    }

    @Deprecated
    @Override
    public ReactorMutableUpdate<T> whereIf(boolean condition, Predicate predicate) {
        delegate.whereIf(condition, predicate);
        return this;
    }

    @Override
    public ReactorMutableUpdate<T> whereIf(boolean condition, Supplier<Predicate> predicate) {
        delegate.whereIf(condition, predicate);
        return this;
    }

    @Override
    public Mono<Integer> execute() {
        return owner.submit(scope -> scope.execute(delegate));
    }
}
