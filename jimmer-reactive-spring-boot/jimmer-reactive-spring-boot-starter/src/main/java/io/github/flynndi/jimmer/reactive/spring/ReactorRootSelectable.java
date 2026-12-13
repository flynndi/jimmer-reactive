package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.ReactiveRootSelectable;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.tuple.*;

public class ReactorRootSelectable {

    final ReactorJSqlClient owner;
    private final ReactiveRootSelectable selectable;

    ReactorRootSelectable(ReactorJSqlClient owner, ReactiveRootSelectable selectable) {
        this.owner = owner;
        this.selectable = selectable;
    }

    public ReactorConfigurableRootQuery<Long> selectCount() {
        return new ReactorConfigurableRootQuery<>(owner, selectable.selectCount());
    }

    public <R> ReactorConfigurableRootQuery<R> select(Selection<R> selection) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(selection));
    }

    public <T1, T2> ReactorConfigurableRootQuery<Tuple2<T1, T2>> select(
            Selection<T1> s1, Selection<T2> s2
    ) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(s1, s2));
    }

    public <T1, T2, T3> ReactorConfigurableRootQuery<Tuple3<T1, T2, T3>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3
    ) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(s1, s2, s3));
    }

    public <T1, T2, T3, T4> ReactorConfigurableRootQuery<Tuple4<T1, T2, T3, T4>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4
    ) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(s1, s2, s3, s4));
    }

    public <T1, T2, T3, T4, T5> ReactorConfigurableRootQuery<Tuple5<T1, T2, T3, T4, T5>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5
    ) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(s1, s2, s3, s4, s5));
    }

    public <T1, T2, T3, T4, T5, T6> ReactorConfigurableRootQuery<Tuple6<T1, T2, T3, T4, T5, T6>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6
    ) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(s1, s2, s3, s4, s5, s6));
    }

    public <T1, T2, T3, T4, T5, T6, T7> ReactorConfigurableRootQuery<Tuple7<T1, T2, T3, T4, T5, T6, T7>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7
    ) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(s1, s2, s3, s4, s5, s6, s7));
    }

    public <T1, T2, T3, T4, T5, T6, T7, T8> ReactorConfigurableRootQuery<Tuple8<T1, T2, T3, T4, T5, T6, T7, T8>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7, Selection<T8> s8
    ) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(s1, s2, s3, s4, s5, s6, s7, s8));
    }

    public <T1, T2, T3, T4, T5, T6, T7, T8, T9> ReactorConfigurableRootQuery<Tuple9<T1, T2, T3, T4, T5, T6, T7, T8, T9>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7, Selection<T8> s8, Selection<T9> s9
    ) {
        return new ReactorConfigurableRootQuery<>(owner, selectable.select(s1, s2, s3, s4, s5, s6, s7, s8, s9));
    }
}
