package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveMutableDelete;
import io.smallrye.mutiny.Uni;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.query.Filterable;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;

import java.util.function.Supplier;

public final class MutinyMutableDelete<T extends TableProxy<?>> implements Filterable {

    private final ReactiveMutableDelete<T> delegate;

    MutinyMutableDelete(ReactiveMutableDelete<T> delegate) {
        this.delegate = delegate;
    }

    public T getTable() {
        return delegate.getTable();
    }

    public MutinyMutableDelete<T> setMode(DeleteMode mode) {
        delegate.setMode(mode);
        return this;
    }

    @Override
    public MutinyMutableDelete<T> where(Predicate... predicates) {
        delegate.where(predicates);
        return this;
    }

    @Deprecated
    @Override
    public MutinyMutableDelete<T> whereIf(boolean condition, Predicate predicate) {
        delegate.whereIf(condition, predicate);
        return this;
    }

    @Override
    public MutinyMutableDelete<T> whereIf(boolean condition, Supplier<Predicate> predicate) {
        delegate.whereIf(condition, predicate);
        return this;
    }

    public Uni<Integer> execute() {
        return Uni.createFrom().completionStage(delegate::execute);
    }
}
