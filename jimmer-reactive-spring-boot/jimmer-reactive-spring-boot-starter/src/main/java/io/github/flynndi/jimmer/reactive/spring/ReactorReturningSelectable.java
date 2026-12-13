// Jimmer Reactive: Adapt Jimmer insert-select commands to asynchronous execution.
package io.github.flynndi.jimmer.reactive.spring;

import java.util.List;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.tuple.*;
import org.babyfish.jimmer.sql.runtime.TupleMapper;

import io.github.flynndi.jimmer.reactive.ReactiveReturningSelectable;

public abstract class ReactorReturningSelectable {

    final ReactorJSqlClient owner;
    private final ReactiveReturningSelectable delegate;

    ReactorReturningSelectable(ReactorJSqlClient owner, ReactiveReturningSelectable delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public <R> ReactorExecutable<List<R>> returning(Selection<R> selection) {
        return owner.prepare(delegate.returning(selection));
    }

    public <T1, T2> ReactorExecutable<List<Tuple2<T1, T2>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2) {
        return owner.prepare(delegate.returning(selection1, selection2));
    }

    public <T1, T2, T3> ReactorExecutable<List<Tuple3<T1, T2, T3>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3) {
        return owner.prepare(delegate.returning(selection1, selection2, selection3));
    }

    public <T1, T2, T3, T4> ReactorExecutable<List<Tuple4<T1, T2, T3, T4>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4) {
        return owner.prepare(delegate.returning(selection1, selection2, selection3, selection4));
    }

    public <T1, T2, T3, T4, T5> ReactorExecutable<List<Tuple5<T1, T2, T3, T4, T5>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5) {
        return owner.prepare(delegate.returning(selection1, selection2, selection3, selection4, selection5));
    }

    public <T1, T2, T3, T4, T5, T6> ReactorExecutable<List<Tuple6<T1, T2, T3, T4, T5, T6>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5,
            Selection<T6> selection6) {
        return owner.prepare(delegate.returning(selection1, selection2, selection3, selection4, selection5, selection6));
    }

    public <T1, T2, T3, T4, T5, T6, T7> ReactorExecutable<List<Tuple7<T1, T2, T3, T4, T5, T6, T7>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5,
            Selection<T6> selection6,
            Selection<T7> selection7) {
        return owner.prepare(
                delegate.returning(selection1, selection2, selection3, selection4, selection5, selection6, selection7));
    }

    public <T1, T2, T3, T4, T5, T6, T7, T8> ReactorExecutable<List<Tuple8<T1, T2, T3, T4, T5, T6, T7, T8>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5,
            Selection<T6> selection6,
            Selection<T7> selection7,
            Selection<T8> selection8) {
        return owner.prepare(delegate.returning(selection1, selection2, selection3, selection4, selection5, selection6,
                selection7, selection8));
    }

    public <T1, T2, T3, T4, T5, T6, T7, T8, T9> ReactorExecutable<List<Tuple9<T1, T2, T3, T4, T5, T6, T7, T8, T9>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5,
            Selection<T6> selection6,
            Selection<T7> selection7,
            Selection<T8> selection8,
            Selection<T9> selection9) {
        return owner.prepare(delegate.returning(selection1, selection2, selection3, selection4, selection5, selection6,
                selection7, selection8, selection9));
    }

    public <R> ReactorExecutable<List<R>> returning(TupleMapper<R> mapper) {
        return owner.prepare(delegate.returning(mapper));
    }
}
