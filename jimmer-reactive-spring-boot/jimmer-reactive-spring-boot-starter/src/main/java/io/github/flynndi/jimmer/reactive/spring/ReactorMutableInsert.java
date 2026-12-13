package io.github.flynndi.jimmer.reactive.spring;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;

import io.github.flynndi.jimmer.reactive.ReactiveMutableInsert;
import reactor.core.publisher.Mono;

public final class ReactorMutableInsert<S extends TableLike<?>>
        extends ReactorReturningSelectable implements ReactorExecutable<Integer> {

    private final ReactiveMutableInsert<S> delegate;

    ReactorMutableInsert(ReactorJSqlClient owner, ReactiveMutableInsert<S> delegate) {
        super(owner, delegate);
        this.delegate = delegate;
    }

    public <T> ReactorMutableInsert<S> set(PropExpression<T> target, Expression<T> source) {
        delegate.set(target, source);
        return this;
    }

    public ReactorMutableInsert<S> onConflictDoNothing() {
        delegate.onConflictDoNothing();
        return this;
    }

    public ReactorMutableInsert<S> onConflictDoNothing(PropExpression<?>... targetProps) {
        delegate.onConflictDoNothing(targetProps);
        return this;
    }

    @Override
    public Mono<Integer> execute() {
        return owner.submit(scope -> scope.executeInsert(delegate));
    }
}
