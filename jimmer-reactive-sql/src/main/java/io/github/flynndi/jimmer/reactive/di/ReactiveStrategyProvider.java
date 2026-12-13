package io.github.flynndi.jimmer.reactive.di;

import org.babyfish.jimmer.sql.di.StrategyProvider;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

/** Resolve a strategy within one SQL client. Provider lookups must not block the calling thread. */
public interface ReactiveStrategyProvider<T> {

    default T get(Class<? extends T> type, ReactiveJSqlClient client) throws Exception {
        return StrategyProvider.newDefaultInstance(type);
    }

    default T get(String ref, ReactiveJSqlClient client) throws Exception {
        throw new UnsupportedOperationException("A framework provider is required for strategy reference: " + ref);
    }
}
