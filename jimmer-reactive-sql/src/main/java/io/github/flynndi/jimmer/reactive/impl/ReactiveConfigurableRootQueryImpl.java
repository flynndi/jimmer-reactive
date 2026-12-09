package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery;
import io.github.flynndi.jimmer.reactive.ReactiveRootSelectable;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;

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
    public ReactiveConfigurableRootQueryImpl<T, R> limit(int limit) {
        return new ReactiveConfigurableRootQueryImpl<>(source, query.limit(limit));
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
