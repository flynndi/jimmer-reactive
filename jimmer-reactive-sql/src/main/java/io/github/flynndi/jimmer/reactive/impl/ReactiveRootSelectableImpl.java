package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery;
import io.github.flynndi.jimmer.reactive.ReactiveRootSelectable;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.ast.tuple.*;

class ReactiveRootSelectableImpl<T extends TableLike<?>> implements ReactiveRootSelectable {

    final QueryExecution execution;
    final MutableRootQuery<T> query;

    ReactiveRootSelectableImpl(QueryExecution execution, MutableRootQuery<T> query) {
        this.execution = execution;
        this.query = query;
    }

    @Override
    public <R> ReactiveConfigurableRootQuery<R> select(Selection<R> selection) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(selection));
    }

    @Override
    public <T1, T2> ReactiveConfigurableRootQuery<Tuple2<T1, T2>> select(
            Selection<T1> s1, Selection<T2> s2
    ) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(s1, s2));
    }

    @Override
    public <T1, T2, T3> ReactiveConfigurableRootQuery<Tuple3<T1, T2, T3>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3
    ) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(s1, s2, s3));
    }

    @Override
    public <T1, T2, T3, T4> ReactiveConfigurableRootQuery<Tuple4<T1, T2, T3, T4>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4
    ) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(s1, s2, s3, s4));
    }

    @Override
    public <T1, T2, T3, T4, T5> ReactiveConfigurableRootQuery<Tuple5<T1, T2, T3, T4, T5>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5
    ) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(s1, s2, s3, s4, s5));
    }

    @Override
    public <T1, T2, T3, T4, T5, T6> ReactiveConfigurableRootQuery<Tuple6<T1, T2, T3, T4, T5, T6>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6
    ) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(s1, s2, s3, s4, s5, s6));
    }

    @Override
    public <T1, T2, T3, T4, T5, T6, T7> ReactiveConfigurableRootQuery<Tuple7<T1, T2, T3, T4, T5, T6, T7>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7
    ) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(s1, s2, s3, s4, s5, s6, s7));
    }

    @Override
    public <T1, T2, T3, T4, T5, T6, T7, T8> ReactiveConfigurableRootQuery<Tuple8<T1, T2, T3, T4, T5, T6, T7, T8>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7, Selection<T8> s8
    ) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(s1, s2, s3, s4, s5, s6, s7, s8));
    }

    @Override
    public <T1, T2, T3, T4, T5, T6, T7, T8, T9> ReactiveConfigurableRootQuery<Tuple9<T1, T2, T3, T4, T5, T6, T7, T8, T9>> select(
            Selection<T1> s1, Selection<T2> s2, Selection<T3> s3,
            Selection<T4> s4, Selection<T5> s5, Selection<T6> s6,
            Selection<T7> s7, Selection<T8> s8, Selection<T9> s9
    ) {
        return new ReactiveConfigurableRootQueryImpl<>(this, query.select(s1, s2, s3, s4, s5, s6, s7, s8, s9));
    }
}
