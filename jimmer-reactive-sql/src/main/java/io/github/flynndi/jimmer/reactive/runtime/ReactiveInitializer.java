package io.github.flynndi.jimmer.reactive.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

/** Register listeners once per built client. Connection-bound views share the initialized client state. */
@FunctionalInterface
public interface ReactiveInitializer {
    void initialize(ReactiveJSqlClient sqlClient) throws Exception;
}
