// Jimmer Reactive: Adapt Jimmer insert-select commands to asynchronous execution.
package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveReturningSelectable;
import io.smallrye.mutiny.Uni;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.tuple.*;
import org.babyfish.jimmer.sql.runtime.TupleMapper;

import java.util.List;

public abstract class MutinyReturningSelectable {

    private final ReactiveReturningSelectable delegate;

    MutinyReturningSelectable(ReactiveReturningSelectable delegate) {
        this.delegate = delegate;
    }

    public <R> MutinyExecutable<List<R>> returning(Selection<R> selection) {
        var command = delegate.returning(selection);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <T1, T2> MutinyExecutable<List<Tuple2<T1, T2>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2
    ) {
        var command = delegate.returning(selection1, selection2);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <T1, T2, T3> MutinyExecutable<List<Tuple3<T1, T2, T3>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3
    ) {
        var command = delegate.returning(selection1, selection2, selection3);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <T1, T2, T3, T4> MutinyExecutable<List<Tuple4<T1, T2, T3, T4>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4
    ) {
        var command = delegate.returning(selection1, selection2, selection3, selection4);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <T1, T2, T3, T4, T5> MutinyExecutable<List<Tuple5<T1, T2, T3, T4, T5>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5
    ) {
        var command = delegate.returning(selection1, selection2, selection3, selection4, selection5);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <T1, T2, T3, T4, T5, T6> MutinyExecutable<List<Tuple6<T1, T2, T3, T4, T5, T6>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5,
            Selection<T6> selection6
    ) {
        var command = delegate.returning(selection1, selection2, selection3, selection4, selection5, selection6);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <T1, T2, T3, T4, T5, T6, T7> MutinyExecutable<List<Tuple7<T1, T2, T3, T4, T5, T6, T7>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5,
            Selection<T6> selection6,
            Selection<T7> selection7
    ) {
        var command = delegate.returning(selection1, selection2, selection3, selection4, selection5, selection6, selection7);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <T1, T2, T3, T4, T5, T6, T7, T8> MutinyExecutable<List<Tuple8<T1, T2, T3, T4, T5, T6, T7, T8>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5,
            Selection<T6> selection6,
            Selection<T7> selection7,
            Selection<T8> selection8
    ) {
        var command = delegate.returning(selection1, selection2, selection3, selection4, selection5, selection6, selection7, selection8);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <T1, T2, T3, T4, T5, T6, T7, T8, T9> MutinyExecutable<List<Tuple9<T1, T2, T3, T4, T5, T6, T7, T8, T9>>> returning(
            Selection<T1> selection1,
            Selection<T2> selection2,
            Selection<T3> selection3,
            Selection<T4> selection4,
            Selection<T5> selection5,
            Selection<T6> selection6,
            Selection<T7> selection7,
            Selection<T8> selection8,
            Selection<T9> selection9
    ) {
        var command = delegate.returning(selection1, selection2, selection3, selection4, selection5, selection6, selection7, selection8, selection9);
        return () -> Uni.createFrom().completionStage(command::execute);
    }

    public <R> MutinyExecutable<List<R>> returning(TupleMapper<R> mapper) {
        var command = delegate.returning(mapper);
        return () -> Uni.createFrom().completionStage(command::execute);
    }
}
