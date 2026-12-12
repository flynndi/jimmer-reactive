package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveMutableUpsert;
import io.smallrye.mutiny.Uni;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;

public final class MutinyMutableUpsert<S extends TableLike<?>>
        extends MutinyReturningSelectable implements MutinyExecutable<Integer> {

    private final ReactiveMutableUpsert<S> delegate;

    MutinyMutableUpsert(ReactiveMutableUpsert<S> delegate) {
        super(delegate);
        this.delegate = delegate;
    }

    public <T> MutinyMutableUpsert<S> key(PropExpression<T> target, Expression<T> source) {
        delegate.key(target, source);
        return this;
    }

    public <T> MutinyMutableUpsert<S> insert(PropExpression<T> target, Expression<T> source) {
        delegate.insert(target, source);
        return this;
    }

    public <T> MutinyMutableUpsert<S> update(PropExpression<T> target, Expression<T> expression) {
        delegate.update(target, expression);
        return this;
    }

    public <T> MutinyMutableUpsert<S> merge(PropExpression<T> target, Expression<T> source) {
        delegate.merge(target, source);
        return this;
    }

    public <T> MutinyMutableUpsert<S> merge(
            PropExpression<T> target,
            Expression<T> insertSource,
            Expression<T> updateExpression
    ) {
        delegate.merge(target, insertSource, updateExpression);
        return this;
    }

    public MutinyMutableUpsert<S> updateWhere(Predicate... predicates) {
        delegate.updateWhere(predicates);
        return this;
    }

    @Override
    public Uni<Integer> execute() {
        return Uni.createFrom().completionStage(delegate::execute);
    }
}
