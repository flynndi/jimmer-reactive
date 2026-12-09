package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.tuple.*;

/** Projection-only view for reselect callbacks. */
public interface ReactiveRootSelectable {

    default ReactiveConfigurableRootQuery<Long> selectCount() {
        return select(Expression.rowCount());
    }

    <R> ReactiveConfigurableRootQuery<R> select(Selection<R> selection);

    <T1, T2> ReactiveConfigurableRootQuery<Tuple2<T1, T2>> select(
            Selection<T1> s1, Selection<T2> s2
    );

    <T1, T2, T3> ReactiveConfigurableRootQuery<Tuple3<T1, T2, T3>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3
    );

    <T1, T2, T3, T4> ReactiveConfigurableRootQuery<Tuple4<T1, T2, T3, T4>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4
    );

    <T1, T2, T3, T4, T5> ReactiveConfigurableRootQuery<Tuple5<T1, T2, T3, T4, T5>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5
    );

    <T1, T2, T3, T4, T5, T6> ReactiveConfigurableRootQuery<Tuple6<T1, T2, T3, T4, T5, T6>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6
    );

    <T1, T2, T3, T4, T5, T6, T7> ReactiveConfigurableRootQuery<Tuple7<T1, T2, T3, T4, T5, T6, T7>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7
    );

    <T1, T2, T3, T4, T5, T6, T7, T8> ReactiveConfigurableRootQuery<Tuple8<T1, T2, T3, T4, T5, T6, T7, T8>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7, Selection<T8> s8
    );

    <T1, T2, T3, T4, T5, T6, T7, T8, T9> ReactiveConfigurableRootQuery<Tuple9<T1, T2, T3, T4, T5, T6, T7, T8, T9>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7, Selection<T8> s8, Selection<T9> s9
    );
}
