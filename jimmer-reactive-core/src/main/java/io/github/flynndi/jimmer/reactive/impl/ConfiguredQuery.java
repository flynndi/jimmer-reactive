package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConfigurableRootQuery;
import io.github.flynndi.jimmer.reactive.ReactiveRootSelectable;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;

import java.util.function.Function;

final class ConfiguredQuery<T extends TableLike<?>, R> extends TypedQuery<R>
        implements ReactiveConfigurableRootQuery<R> {

    private final Selections<T> source;
    private final ConfigurableRootQuery<T, R> query;

    ConfiguredQuery(Selections<T> source, ConfigurableRootQuery<T, R> query) {
        super(source.execution, query);
        this.source = source;
        this.query = query;
    }

    @Override
    public ConfiguredQuery<T, R> limit(int limit) {
        return new ConfiguredQuery<>(source, query.limit(limit));
    }

    @Override
    public ConfiguredQuery<T, R> offset(long offset) {
        return new ConfiguredQuery<>(source, query.offset(offset));
    }

    @Override
    public ConfiguredQuery<T, R> limit(int limit, long offset) {
        return new ConfiguredQuery<>(source, query.limit(limit, offset));
    }

    @Override
    public ConfiguredQuery<T, R> distinct() {
        return new ConfiguredQuery<>(source, query.distinct());
    }

    @Override
    @SuppressWarnings("unchecked")
    public <X> ConfiguredQuery<T, X> reselect(
            Function<ReactiveRootSelectable, ReactiveConfigurableRootQuery<X>> block
    ) {
        var projected = query.<X>reselect((root, table) -> {
            var view = new Selections<>(execution, root);
            var result = block.apply(view);
            if (!(result instanceof ConfiguredQuery<?, X> selected) || selected.source != view) {
                throw new IllegalArgumentException("Use the supplied reselect view to build the projection");
            }
            // The owner check guarantees that the selected table is this root's T.
            return (ConfigurableRootQuery<T, X>) selected.query;
        });
        return new ConfiguredQuery<>(source, projected);
    }
}
