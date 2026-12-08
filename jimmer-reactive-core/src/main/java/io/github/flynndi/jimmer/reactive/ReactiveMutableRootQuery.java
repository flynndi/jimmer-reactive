package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;

import java.util.concurrent.CompletionStage;

public interface ReactiveMutableRootQuery<T extends TableProxy<?>> {

    ReactiveMutableRootQuery<T> where(Predicate... predicates);

    ReactiveMutableRootQuery<T> orderBy(Order... orders);

    ReactiveMutableRootQuery<T> orderBy(Expression<?>... expressions);

    CompletionStage<Boolean> exists();

    <R> ReactiveConfigurableRootQuery<R> select(Selection<R> selection);
}
