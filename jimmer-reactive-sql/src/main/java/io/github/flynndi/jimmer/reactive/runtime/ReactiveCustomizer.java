package io.github.flynndi.jimmer.reactive.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

/** Configure the builder before metadata is created. Runs synchronously, without database access. */
@FunctionalInterface
public interface ReactiveCustomizer {
    void customize(ReactiveJSqlClient.Builder builder) throws Exception;
}
