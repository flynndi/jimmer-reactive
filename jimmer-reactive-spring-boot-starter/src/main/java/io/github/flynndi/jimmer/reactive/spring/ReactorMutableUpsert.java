package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.ReactiveMutableUpsert;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import reactor.core.publisher.Mono;

public final class ReactorMutableUpsert<S extends TableLike<?>>
        extends ReactorReturningSelectable implements ReactorExecutable<Integer> {

    private final ReactiveMutableUpsert<S> delegate;

    ReactorMutableUpsert(ReactorJSqlClient owner, ReactiveMutableUpsert<S> delegate) {
        super(owner, delegate);
        this.delegate = delegate;
    }

    public <T> ReactorMutableUpsert<S> key(PropExpression<T> target, Expression<T> source) {
        delegate.key(target, source);
        return this;
    }

    public <T> ReactorMutableUpsert<S> insert(PropExpression<T> target, Expression<T> source) {
        delegate.insert(target, source);
        return this;
    }

    public <T> ReactorMutableUpsert<S> update(PropExpression<T> target, Expression<T> expression) {
        delegate.update(target, expression);
        return this;
    }

    public <T> ReactorMutableUpsert<S> merge(PropExpression<T> target, Expression<T> source) {
        delegate.merge(target, source);
        return this;
    }

    public <T> ReactorMutableUpsert<S> merge(
            PropExpression<T> target,
            Expression<T> insertSource,
            Expression<T> updateExpression
    ) {
        delegate.merge(target, insertSource, updateExpression);
        return this;
    }

    public ReactorMutableUpsert<S> updateWhere(Predicate... predicates) {
        delegate.updateWhere(predicates);
        return this;
    }

    @Override
    public Mono<Integer> execute() {
        return owner.submit(scope -> scope.executeInsert(delegate));
    }
}
