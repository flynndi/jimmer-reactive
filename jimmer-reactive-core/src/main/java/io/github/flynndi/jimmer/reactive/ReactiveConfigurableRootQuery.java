package io.github.flynndi.jimmer.reactive;

import java.util.function.Function;

public interface ReactiveConfigurableRootQuery<R> extends ReactiveTypedRootQuery<R> {

    ReactiveConfigurableRootQuery<R> limit(int limit);

    ReactiveConfigurableRootQuery<R> offset(long offset);

    ReactiveConfigurableRootQuery<R> limit(int limit, long offset);

    ReactiveConfigurableRootQuery<R> distinct();

    /** Replace only the projection. Capture the original table in the callback. */
    <X> ReactiveConfigurableRootQuery<X> reselect(
            Function<ReactiveRootSelectable, ReactiveConfigurableRootQuery<X>> block
    );
}
