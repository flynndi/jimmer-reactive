package io.github.flynndi.jimmer.reactive.spring;

import java.util.List;

import io.github.flynndi.jimmer.reactive.ReactiveTypedRootQuery;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class ReactorTypedRootQuery<R> implements ReactorExecutable<List<R>> {

    final ReactorJSqlClient owner;
    private final ReactiveTypedRootQuery<R> query;

    ReactorTypedRootQuery(ReactorJSqlClient owner, ReactiveTypedRootQuery<R> query) {
        this.owner = owner;
        this.query = query;
    }

    @Override
    public Mono<List<R>> execute() {
        return owner.submit(scope -> scope.bind(query).execute());
    }

    /**
     * Stream within a Spring transaction using the default batch size. The driver may
     * buffer the entire result. See {@link #stream(int)}.
     */
    public Flux<R> stream() {
        return owner.submitMany(scope -> scope.bind(query).stream());
    }

    /**
     * Keep the transaction open while consuming rows. The driver may ignore the preferred
     * fetch size or continue reading after cancellation.
     *
     * @see ReactiveTypedRootQuery#stream(int)
     * @see io.github.flynndi.jimmer.reactive.r2dbc
     */
    public Flux<R> stream(int batchSize) {
        return owner.submitMany(scope -> scope.bind(query).stream(batchSize));
    }

    public Mono<R> fetchOne() {
        return owner.submit(scope -> scope.bind(query).fetchOne());
    }

    public Mono<R> fetchOneOrNull() {
        return owner.submit(scope -> scope.bind(query).fetchOneOrNull());
    }

    public Mono<R> fetchFirst() {
        return owner.submit(scope -> scope.bind(query).fetchFirst());
    }

    public Mono<R> fetchFirstOrNull() {
        return owner.submit(scope -> scope.bind(query).fetchFirstOrNull());
    }

    public ReactorTypedRootQuery<R> union(ReactorTypedRootQuery<R> other) {
        return new ReactorTypedRootQuery<>(owner, query.union(operand(other)));
    }

    public ReactorTypedRootQuery<R> unionAll(ReactorTypedRootQuery<R> other) {
        return new ReactorTypedRootQuery<>(owner, query.unionAll(operand(other)));
    }

    private ReactiveTypedRootQuery<R> operand(ReactorTypedRootQuery<R> other) {
        if (other == null || other.owner != owner) {
            throw new IllegalArgumentException("Merged queries must share the same Reactor client and connection scope");
        }
        return other.query;
    }
}
