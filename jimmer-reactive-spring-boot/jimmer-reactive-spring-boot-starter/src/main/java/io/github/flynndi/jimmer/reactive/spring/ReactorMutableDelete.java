package io.github.flynndi.jimmer.reactive.spring;

import java.util.function.Supplier;

import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.query.Filterable;
import org.babyfish.jimmer.sql.ast.table.Table;

import io.github.flynndi.jimmer.reactive.ReactiveMutableDelete;
import reactor.core.publisher.Mono;

public final class ReactorMutableDelete<T extends Table<?>> implements Filterable, ReactorExecutable<Integer> {

    private final ReactorJSqlClient owner;
    private final ReactiveMutableDelete<T> delegate;

    ReactorMutableDelete(ReactorJSqlClient owner, ReactiveMutableDelete<T> delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public T getTable() {
        return delegate.getTable();
    }

    public ReactorMutableDelete<T> setMode(DeleteMode mode) {
        delegate.setMode(mode);
        return this;
    }

    @Override
    public ReactorMutableDelete<T> where(Predicate... predicates) {
        delegate.where(predicates);
        return this;
    }

    @Deprecated
    @Override
    public ReactorMutableDelete<T> whereIf(boolean condition, Predicate predicate) {
        delegate.whereIf(condition, predicate);
        return this;
    }

    @Override
    public ReactorMutableDelete<T> whereIf(boolean condition, Supplier<Predicate> predicate) {
        delegate.whereIf(condition, predicate);
        return this;
    }

    @Override
    public Mono<Integer> execute() {
        return owner.submit(scope -> scope.execute(delegate));
    }
}
