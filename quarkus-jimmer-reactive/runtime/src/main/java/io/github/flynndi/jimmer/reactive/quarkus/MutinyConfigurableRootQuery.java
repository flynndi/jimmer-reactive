package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery;
import io.github.flynndi.jimmer.reactive.ReactivePageFactory;
import io.smallrye.mutiny.Uni;
import org.babyfish.jimmer.Page;
import org.babyfish.jimmer.Slice;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;

import java.util.function.Function;

public final class MutinyConfigurableRootQuery<R> extends MutinyTypedRootQuery<R> {

    private final ReactiveConfigurableRootQuery<R> query;

    MutinyConfigurableRootQuery(ReactiveConfigurableRootQuery<R> query) {
        super(query);
        this.query = query;
    }

    public MutinyConfigurableRootQuery<R> limit(int limit) {
        return new MutinyConfigurableRootQuery<>(query.limit(limit));
    }

    public MutinyConfigurableRootQuery<R> offset(long offset) {
        return new MutinyConfigurableRootQuery<>(query.offset(offset));
    }

    public MutinyConfigurableRootQuery<R> limit(int limit, long offset) {
        return new MutinyConfigurableRootQuery<>(query.limit(limit, offset));
    }

    public MutinyConfigurableRootQuery<R> distinct() {
        return new MutinyConfigurableRootQuery<>(query.distinct());
    }

    public Uni<Boolean> exists() {
        return Uni.createFrom().completionStage(query::exists);
    }

    public Uni<Long> fetchUnlimitedCount() {
        return Uni.createFrom().completionStage(query::fetchUnlimitedCount);
    }

    public Uni<Page<R>> fetchPage(int pageIndex, int pageSize) {
        return Uni.createFrom().completionStage(() -> query.fetchPage(pageIndex, pageSize));
    }

    public <P> Uni<P> fetchPage(int pageIndex, int pageSize, ReactivePageFactory<R, P> factory) {
        return Uni.createFrom().completionStage(() -> query.fetchPage(pageIndex, pageSize, factory));
    }

    public Uni<Slice<R>> fetchSlice(int limit, int offset) {
        return Uni.createFrom().completionStage(() -> query.fetchSlice(limit, offset));
    }

    public MutinyConfigurableRootQuery<R> setReverseSortOptimizationEnabled(boolean enabled) {
        return new MutinyConfigurableRootQuery<>(query.setReverseSortOptimizationEnabled(enabled));
    }

    public MutinyConfigurableRootQuery<R> forUpdate() {
        return new MutinyConfigurableRootQuery<>(query.forUpdate());
    }

    public MutinyConfigurableRootQuery<R> forUpdate(boolean forUpdate) {
        return new MutinyConfigurableRootQuery<>(query.forUpdate(forUpdate));
    }

    public MutinyConfigurableRootQuery<R> forUpdate(LockMode mode, LockWait wait) {
        return new MutinyConfigurableRootQuery<>(query.forUpdate(mode, wait));
    }

    public <X> MutinyConfigurableRootQuery<X> reselect(
            Function<MutinyRootSelectable, MutinyConfigurableRootQuery<X>> block
    ) {
        return new MutinyConfigurableRootQuery<>(query.reselect(view -> {
            var selected = block.apply(new MutinyRootSelectable(view));
            return selected == null ? null : selected.query;
        }));
    }
}
