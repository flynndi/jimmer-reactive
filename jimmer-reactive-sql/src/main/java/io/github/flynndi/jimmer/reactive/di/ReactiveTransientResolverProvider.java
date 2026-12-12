package io.github.flynndi.jimmer.reactive.di;

import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;

/** Locates an @Transient resolver by implementation class or by its configured ref. */
public interface ReactiveTransientResolverProvider extends ReactiveStrategyProvider<ReactiveTransientResolver<?, ?>> {
}
