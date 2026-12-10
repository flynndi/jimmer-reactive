package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.query.Filterable;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;

import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** A single-table physical delete. An empty predicate deletes every row allowed by the filters. */
public interface ReactiveMutableDelete<T extends TableProxy<?>> extends Filterable {

    T getTable();

    @Override
    ReactiveMutableDelete<T> where(Predicate... predicates);

    @Deprecated
    @Override
    default ReactiveMutableDelete<T> whereIf(boolean condition, Predicate predicate) {
        Filterable.super.whereIf(condition, predicate);
        return this;
    }

    @Override
    default ReactiveMutableDelete<T> whereIf(boolean condition, Supplier<Predicate> block) {
        Filterable.super.whereIf(condition, block);
        return this;
    }

    ReactiveMutableDelete<T> setMode(DeleteMode mode);

    CompletionStage<Integer> execute();
}
