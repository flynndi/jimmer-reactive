package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.babyfish.jimmer.sql.ast.impl.query.SingleResultMode;
import org.babyfish.jimmer.sql.ast.impl.query.TypedRootQueryImplementor;
import org.babyfish.jimmer.sql.ast.query.TypedRootQuery;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery;

class ReactiveTypedRootQueryImpl<R> implements ReactiveTypedRootQuery<R> {

    final QueryExecution execution;
    private final TypedRootQueryImplementor<R> query;

    ReactiveTypedRootQueryImpl(QueryExecution execution, TypedRootQuery<R> query) {
        this.execution = execution;
        this.query = (TypedRootQueryImplementor<R>) query;
    }

    ReactiveTypedRootQuery<R> withExecution(QueryExecution execution) {
        return new ReactiveTypedRootQueryImpl<>(execution, query);
    }

    @Override
    public CompletionStage<List<R>> execute() {
        return execution.execute(query);
    }

    @Override
    public Flow.Publisher<R> stream() {
        return stream(execution.client().getDefaultBatchSize());
    }

    @Override
    public Flow.Publisher<R> stream(int batchSize) {
        return execution.stream(query, batchSize);
    }

    @Override
    public CompletionStage<R> fetchOne() {
        return single(SingleResultMode.ONE);
    }

    @Override
    public CompletionStage<@Nullable R> fetchOneOrNull() {
        return single(SingleResultMode.ONE_OR_NULL);
    }

    @Override
    public CompletionStage<R> fetchFirst() {
        return single(SingleResultMode.FIRST);
    }

    @Override
    public CompletionStage<@Nullable R> fetchFirstOrNull() {
        return single(SingleResultMode.FIRST_OR_NULL);
    }

    private CompletionStage<R> single(SingleResultMode mode) {
        return execution.execute(mode.limit(query), mode::read);
    }

    @Override
    public ReactiveTypedRootQuery<R> union(ReactiveTypedRootQuery<R> other) {
        return new ReactiveTypedRootQueryImpl<>(execution, TypedRootQuery.union(query, operand(other)));
    }

    @Override
    public ReactiveTypedRootQuery<R> unionAll(ReactiveTypedRootQuery<R> other) {
        return new ReactiveTypedRootQueryImpl<>(execution, TypedRootQuery.unionAll(query, operand(other)));
    }

    private TypedRootQuery<R> operand(ReactiveTypedRootQuery<R> other) {
        if (!(other instanceof ReactiveTypedRootQueryImpl<R> branch) || branch.execution != execution) {
            throw new IllegalArgumentException("Merged queries must share the same client and connection scope");
        }
        if (query.getTupleCreator() != branch.query.getTupleCreator()) {
            throw new IllegalArgumentException("Merged queries must use the same tuple mapper");
        }
        return branch.query;
    }
}
