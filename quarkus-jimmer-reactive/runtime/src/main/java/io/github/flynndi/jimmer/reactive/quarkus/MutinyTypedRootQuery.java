package io.github.flynndi.jimmer.reactive.quarkus;

import java.util.List;
import java.util.concurrent.Flow;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

public class MutinyTypedRootQuery<R> {

    private final ReactiveTypedRootQuery<R> query;

    MutinyTypedRootQuery(ReactiveTypedRootQuery<R> query) {
        this.query = query;
    }

    public Uni<List<R>> execute() {
        return Uni.createFrom().completionStage(query::execute);
    }

    /**
     * Stream within an active transaction using the default batch size. The driver may
     * buffer the entire result. The H2 JDBC bridge does not support streaming.
     * See {@link #stream(int)}.
     */
    public Multi<R> stream() {
        return rows(query.stream());
    }

    /**
     * Keep the transaction open while consuming rows. The driver may ignore the preferred
     * fetch size or continue reading after cancellation. For H2 over Vert.x JDBC,
     * use {@link #execute()} or pagination instead.
     *
     * @see ReactiveTypedRootQuery#stream(int)
     * @see io.github.flynndi.jimmer.reactive.vertx
     */
    public Multi<R> stream(int batchSize) {
        return rows(query.stream(batchSize));
    }

    // The first request borrows the connection. Quarkus looks up its transaction on that context.
    static <R> Multi<R> rows(Flow.Publisher<R> publisher) {
        var rows = Multi.createFrom().publisher(publisher);
        return Multi.createFrom().deferred(() -> {
            var owner = Vertx.currentContext();
            if (owner == null || !owner.isEventLoopContext())
                return rows;
            return rows.runSubscriptionOn(task -> {
                if (Vertx.currentContext() == owner && Context.isOnEventLoopThread())
                    task.run();
                else
                    owner.runOnContext(ignored -> task.run());
            });
        });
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
