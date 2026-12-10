package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.query.Filterable;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** A single-table update. Without a user predicate it updates every row allowed by the filters. */
public interface ReactiveMutableUpdate<T extends TableProxy<?>> extends Filterable {

    T getTable();

    <X> ReactiveMutableUpdate<T> set(PropExpression<X> path, @Nullable X value);

    <X> ReactiveMutableUpdate<T> set(PropExpression<X> path, Expression<X> value);

    @Override
    ReactiveMutableUpdate<T> where(Predicate... predicates);

    @Override
    @Deprecated
    default ReactiveMutableUpdate<T> whereIf(boolean condition, Predicate predicate) {
        Filterable.super.whereIf(condition, predicate);
        return this;
    }

    @Override
    default ReactiveMutableUpdate<T> whereIf(boolean condition, Supplier<Predicate> predicate) {
        Filterable.super.whereIf(condition, predicate);
        return this;
    }

    CompletionStage<Integer> execute();
}
