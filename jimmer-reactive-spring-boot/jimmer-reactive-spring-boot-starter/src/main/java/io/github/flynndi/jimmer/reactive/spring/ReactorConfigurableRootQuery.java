package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery;
import io.github.flynndi.jimmer.reactive.ReactivePageFactory;
import org.babyfish.jimmer.Page;
import org.babyfish.jimmer.Slice;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import reactor.core.publisher.Mono;

import java.util.function.Function;

public final class ReactorConfigurableRootQuery<R> extends ReactorTypedRootQuery<R> {

    private final ReactiveConfigurableRootQuery<R> query;

    ReactorConfigurableRootQuery(ReactorJSqlClient owner, ReactiveConfigurableRootQuery<R> query) {
        super(owner, query);
        this.query = query;
    }

    public ReactorConfigurableRootQuery<R> limit(int limit) {
        return new ReactorConfigurableRootQuery<>(owner, query.limit(limit));
    }

    public ReactorConfigurableRootQuery<R> offset(long offset) {
        return new ReactorConfigurableRootQuery<>(owner, query.offset(offset));
    }

    public ReactorConfigurableRootQuery<R> limit(int limit, long offset) {
        return new ReactorConfigurableRootQuery<>(owner, query.limit(limit, offset));
    }

    public ReactorConfigurableRootQuery<R> distinct() {
        return new ReactorConfigurableRootQuery<>(owner, query.distinct());
    }

    public Mono<Boolean> exists() {
        return owner.submit(scope -> scope.bind(query).exists());
    }

    public Mono<Long> fetchUnlimitedCount() {
        return owner.submit(scope -> scope.bind(query).fetchUnlimitedCount());
    }

    public Mono<Page<R>> fetchPage(int pageIndex, int pageSize) {
        return owner.submit(scope -> scope.bind(query).fetchPage(pageIndex, pageSize));
    }

    public <P> Mono<P> fetchPage(int pageIndex, int pageSize, ReactivePageFactory<R, P> factory) {
        return owner.submit(scope -> scope.bind(query).fetchPage(pageIndex, pageSize, factory));
    }

    public Mono<Slice<R>> fetchSlice(int limit, int offset) {
        return owner.submit(scope -> scope.bind(query).fetchSlice(limit, offset));
    }

    public ReactorConfigurableRootQuery<R> setReverseSortOptimizationEnabled(boolean enabled) {
        return new ReactorConfigurableRootQuery<>(owner, query.setReverseSortOptimizationEnabled(enabled));
    }

    public ReactorConfigurableRootQuery<R> forUpdate() {
        return new ReactorConfigurableRootQuery<>(owner, query.forUpdate());
    }

    public ReactorConfigurableRootQuery<R> forUpdate(boolean forUpdate) {
        return new ReactorConfigurableRootQuery<>(owner, query.forUpdate(forUpdate));
    }

    public ReactorConfigurableRootQuery<R> forUpdate(LockMode mode, LockWait wait) {
        return new ReactorConfigurableRootQuery<>(owner, query.forUpdate(mode, wait));
    }

    public <X> ReactorConfigurableRootQuery<X> reselect(
            Function<ReactorRootSelectable, ReactorConfigurableRootQuery<X>> block
    ) {
        return new ReactorConfigurableRootQuery<>(owner, query.reselect(view -> {
            var selected = block.apply(new ReactorRootSelectable(owner, view));
            return selected == null ? null : selected.query;
        }));
    }
}
