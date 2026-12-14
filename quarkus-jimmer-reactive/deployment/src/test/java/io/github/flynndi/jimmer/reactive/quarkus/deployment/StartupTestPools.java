package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.vertx.sqlclient.Pool;

@Singleton
class StartupTestPools {
    @Produces
    @ApplicationScoped
    Pool defaults() {
        throw new IllegalStateException("default unavailable");
    }

    @Produces
    @ApplicationScoped
    @ReactiveDataSource("inventory")
    Pool inventory() {
        throw new IllegalStateException("inventory unavailable");
    }

    @Produces
    @ApplicationScoped
    @ReactiveDataSource("paused")
    Pool paused() {
        throw new AssertionError("paused pool used");
    }
}
