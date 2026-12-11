package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveRootSelectable;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.tuple.*;

public class MutinyRootSelectable {

    private final ReactiveRootSelectable selectable;

    MutinyRootSelectable(ReactiveRootSelectable selectable) {
        this.selectable = selectable;
    }

    public MutinyConfigurableRootQuery<Long> selectCount() {
        return new MutinyConfigurableRootQuery<>(selectable.selectCount());
    }

    public <R> MutinyConfigurableRootQuery<R> select(Selection<R> selection) {
        return new MutinyConfigurableRootQuery<>(selectable.select(selection));
    }

    public <T1, T2> MutinyConfigurableRootQuery<Tuple2<T1, T2>> select(
            Selection<T1> s1, Selection<T2> s2
    ) {
        return new MutinyConfigurableRootQuery<>(selectable.select(s1, s2));
    }

    public <T1, T2, T3> MutinyConfigurableRootQuery<Tuple3<T1, T2, T3>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3
    ) {
        return new MutinyConfigurableRootQuery<>(selectable.select(s1, s2, s3));
    }

    public <T1, T2, T3, T4> MutinyConfigurableRootQuery<Tuple4<T1, T2, T3, T4>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4
    ) {
        return new MutinyConfigurableRootQuery<>(selectable.select(s1, s2, s3, s4));
    }

    public <T1, T2, T3, T4, T5> MutinyConfigurableRootQuery<Tuple5<T1, T2, T3, T4, T5>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5
    ) {
        return new MutinyConfigurableRootQuery<>(selectable.select(s1, s2, s3, s4, s5));
    }

    public <T1, T2, T3, T4, T5, T6> MutinyConfigurableRootQuery<Tuple6<T1, T2, T3, T4, T5, T6>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6
    ) {
        return new MutinyConfigurableRootQuery<>(selectable.select(s1, s2, s3, s4, s5, s6));
    }

    public <T1, T2, T3, T4, T5, T6, T7> MutinyConfigurableRootQuery<Tuple7<T1, T2, T3, T4, T5, T6, T7>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7
    ) {
        return new MutinyConfigurableRootQuery<>(selectable.select(s1, s2, s3, s4, s5, s6, s7));
    }

    public <T1, T2, T3, T4, T5, T6, T7, T8> MutinyConfigurableRootQuery<Tuple8<T1, T2, T3, T4, T5, T6, T7, T8>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7, Selection<T8> s8
    ) {
        return new MutinyConfigurableRootQuery<>(selectable.select(s1, s2, s3, s4, s5, s6, s7, s8));
    }

    public <T1, T2, T3, T4, T5, T6, T7, T8, T9> MutinyConfigurableRootQuery<Tuple9<T1, T2, T3, T4, T5, T6, T7, T8, T9>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7, Selection<T8> s8, Selection<T9> s9
    ) {
        return new MutinyConfigurableRootQuery<>(selectable.select(s1, s2, s3, s4, s5, s6, s7, s8, s9));
    }
}
