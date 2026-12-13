package io.github.flynndi.jimmer.reactive.quarkus;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;

import io.github.flynndi.jimmer.reactive.ReactiveMutableInsert;
import io.smallrye.mutiny.Uni;

public final class MutinyMutableInsert<S extends TableLike<?>>
        extends MutinyReturningSelectable implements MutinyExecutable<Integer> {

    private final ReactiveMutableInsert<S> delegate;

    MutinyMutableInsert(ReactiveMutableInsert<S> delegate) {
        super(delegate);
        this.delegate = delegate;
    }

    public <T> MutinyMutableInsert<S> set(PropExpression<T> target, Expression<T> source) {
        delegate.set(target, source);
        return this;
    }

    public MutinyMutableInsert<S> onConflictDoNothing() {
        delegate.onConflictDoNothing();
        return this;
    }

    public MutinyMutableInsert<S> onConflictDoNothing(PropExpression<?>... targetProps) {
        delegate.onConflictDoNothing(targetProps);
        return this;
    }

    @Override
    public Uni<Integer> execute() {
        return Uni.createFrom().completionStage(delegate::execute);
    }
}
