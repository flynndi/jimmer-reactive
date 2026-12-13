package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery;
import io.github.flynndi.jimmer.reactive.ReactivePageFactory;
import io.github.flynndi.jimmer.reactive.ReactiveRootSelectable;
import org.babyfish.jimmer.Slice;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class ReactiveConfigurableRootQueryImpl<T extends TableLike<?>, R> extends ReactiveTypedRootQueryImpl<R>
        implements ReactiveConfigurableRootQuery<R> {

    private final ReactiveRootSelectableImpl<T> source;
    private final ConfigurableRootQuery<T, R> query;

    ReactiveConfigurableRootQueryImpl(ReactiveRootSelectableImpl<T> source, ConfigurableRootQuery<T, R> query) {
        super(source.execution, query);
        this.source = source;
        this.query = query;
    }

    @Override
    ReactiveConfigurableRootQuery<R> withExecution(QueryExecution execution) {
        return new ReactiveConfigurableRootQueryImpl<>(new ReactiveRootSelectableImpl<>(execution, source.query), query);
    }

    @Override
    public ReactiveConfigurableRootQueryImpl<T, R> limit(int limit) {
        return new ReactiveConfigurableRootQueryImpl<>(source, query.limit(limit));
    }

    @Override
    public CompletionStage<Slice<R>> fetchSlice(int limit, int offset) {
        if (limit < 1 || limit == Integer.MAX_VALUE) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "limit must be positive and leave room for one extra row"));
        }
        if (offset < 0) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("offset cannot be less than 0"));
        }
        return execution.execute(query.limit(limit + 1, offset), rows -> {
            boolean isTail = rows.size() <= limit;
            return new Slice<>(isTail ? rows : rows.subList(0, limit), offset == 0, isTail);
        });
    }

    @Override
    public ReactiveConfigurableRootQueryImpl<T, R> offset(long offset) {
        return new ReactiveConfigurableRootQueryImpl<>(source, query.offset(offset));
    }

    @Override
    public ReactiveConfigurableRootQueryImpl<T, R> limit(int limit, long offset) {
        return new ReactiveConfigurableRootQueryImpl<>(source, query.limit(limit, offset));
    }

    @Override
    public ReactiveConfigurableRootQueryImpl<T, R> distinct() {
        return new ReactiveConfigurableRootQueryImpl<>(source, query.distinct());
    }

    @Override
    public CompletionStage<Boolean> exists() {
        return execution.exists(query);
    }

    @Override
    public CompletionStage<Long> fetchUnlimitedCount() {
        return execution.unlimitedCount(query);
    }

    @Override
    public <P> CompletionStage<P> fetchPage(int pageIndex, int pageSize, ReactivePageFactory<R, P> factory) {
        return ReactivePages.fetch(execution, query, pageIndex, pageSize, factory);
    }

    @Override
    public ReactiveConfigurableRootQuery<R> setReverseSortOptimizationEnabled(boolean enabled) {
        return new ReactiveConfigurableRootQueryImpl<>(source, query.setReverseSortOptimizationEnabled(enabled));
    }

    @Override
    public ReactiveConfigurableRootQuery<R> forUpdate(boolean forUpdate) {
        return new ReactiveConfigurableRootQueryImpl<>(source, query.forUpdate(forUpdate));
    }

    @Override
    public ReactiveConfigurableRootQuery<R> forUpdate(LockMode mode, LockWait wait) {
        return new ReactiveConfigurableRootQueryImpl<>(source, query.forUpdate(mode, wait));
    }

    @Override
    @SuppressWarnings("unchecked")
    public <X> ReactiveConfigurableRootQueryImpl<T, X> reselect(
            Function<ReactiveRootSelectable, ReactiveConfigurableRootQuery<X>> block
    ) {
        var projected = query.<X>reselect((root, table) -> {
            var view = new ReactiveRootSelectableImpl<>(execution, root);
            var result = block.apply(view);
            if (!(result instanceof ReactiveConfigurableRootQueryImpl<?, X> selected) || selected.source != view) {
                throw new IllegalArgumentException("Use the supplied reselect view to build the projection");
            }
            // The owner check guarantees that the selected table is this root's T.
            return (ConfigurableRootQuery<T, X>) selected.query;
        });
        return new ReactiveConfigurableRootQueryImpl<>(source, projected);
    }
}
