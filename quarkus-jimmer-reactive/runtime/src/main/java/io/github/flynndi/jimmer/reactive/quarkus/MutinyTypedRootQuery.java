package io.github.flynndi.jimmer.reactive.quarkus;

import java.util.List;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;

public class MutinyTypedRootQuery<R> {

    private final ReactiveTypedRootQuery<R> query;

    MutinyTypedRootQuery(ReactiveTypedRootQuery<R> query) {
        this.query = query;
    }

    public Uni<List<R>> execute() {
        return Uni.createFrom().completionStage(query::execute);
    }

    /** Consume within an active transaction using the client's default batch size. */
    public Multi<R> stream() {
        return Multi.createFrom().publisher(query.stream());
    }

    /** @see ReactiveTypedRootQuery#stream(int) */
    public Multi<R> stream(int batchSize) {
        return Multi.createFrom().publisher(query.stream(batchSize));
    }

    public Uni<R> fetchOne() {
        return Uni.createFrom().completionStage(query::fetchOne);
    }

    public Uni<@Nullable R> fetchOneOrNull() {
        return Uni.createFrom().completionStage(query::fetchOneOrNull);
    }

    public Uni<R> fetchFirst() {
        return Uni.createFrom().completionStage(query::fetchFirst);
    }

    public Uni<@Nullable R> fetchFirstOrNull() {
        return Uni.createFrom().completionStage(query::fetchFirstOrNull);
    }

    public MutinyTypedRootQuery<R> union(MutinyTypedRootQuery<R> other) {
        return new MutinyTypedRootQuery<>(query.union(other == null ? null : other.query));
    }

    public MutinyTypedRootQuery<R> unionAll(MutinyTypedRootQuery<R> other) {
        return new MutinyTypedRootQuery<>(query.unionAll(other == null ? null : other.query));
    }
}
