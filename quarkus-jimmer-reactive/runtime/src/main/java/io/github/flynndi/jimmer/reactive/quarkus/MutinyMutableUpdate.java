package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveMutableUpdate;
import io.smallrye.mutiny.Uni;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.query.Filterable;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.jspecify.annotations.Nullable;

import java.util.function.Supplier;

public final class MutinyMutableUpdate<T extends TableProxy<?>> implements Filterable {

    private final ReactiveMutableUpdate<T> delegate;

    MutinyMutableUpdate(ReactiveMutableUpdate<T> delegate) {
        this.delegate = delegate;
    }

    public T getTable() {
        return delegate.getTable();
    }

    public <X> MutinyMutableUpdate<T> set(PropExpression<X> path, @Nullable X value) {
        delegate.set(path, value);
        return this;
    }

    public <X> MutinyMutableUpdate<T> set(PropExpression<X> path, Expression<X> value) {
        delegate.set(path, value);
        return this;
    }

    @Override
    public MutinyMutableUpdate<T> where(Predicate... predicates) {
        delegate.where(predicates);
        return this;
    }

    @Deprecated
    @Override
    public MutinyMutableUpdate<T> whereIf(boolean condition, Predicate predicate) {
        delegate.whereIf(condition, predicate);
        return this;
    }

    @Override
    public MutinyMutableUpdate<T> whereIf(boolean condition, Supplier<Predicate> predicate) {
        delegate.whereIf(condition, predicate);
        return this;
    }

    public Uni<Integer> execute() {
        return Uni.createFrom().completionStage(delegate::execute);
    }
}
