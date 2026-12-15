package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.quarkus.it.Book;
import io.github.flynndi.jimmer.reactive.quarkus.it.FilterFolderProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.TestCache;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTestProfile;

public class QueryCacheProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of("quarkus.datasource.\"inventory\".db-kind", "postgresql",
                "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                "quarkus.datasource.\"inventory\".reactive.url", "${quarkus.datasource.reactive.url}",
                "quarkus.datasource.\"inventory\".username", "${quarkus.datasource.username:}",
                "quarkus.datasource.\"inventory\".password", "${quarkus.datasource.password:}",
                "quarkus.jimmer-reactive.transaction-cache.enabled", "true",
                "quarkus.jimmer-reactive.\"inventory\".transaction-cache.enabled", "true",
                "quarkus.jimmer-reactive.transaction-cache.flush-interval", "1h",
                "quarkus.jimmer-reactive.\"inventory\".transaction-cache.flush-interval", "1h");
    }

    static final class State {
        final TestCache books = new TestCache();
        int defaultFactories;
        int inventoryFactories;
        int globalAbandoned;
        int inventoryAbandoned;
        int inventoryEvictions;
    }

    @Produces
    @Singleton
    State state() {
        return new State();
    }

    record BookFactory(TestCache cache) implements ReactiveCacheFactory {
        @Override
        public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
            return type.getJavaClass() == Book.class ? cache : null;
        }

        @Override
        public ReactiveCache<?, ?> createAssociatedIdListCache(ImmutableProp prop) {
            return prop.equals(FilterFolderProps.CHILDREN.unwrap()) ? new TestCache() : null;
        }
    }

    @Produces
    ReactiveCacheFactory defaults(State state) {
        state.defaultFactories++;
        return new BookFactory(state.books);
    }

    @Produces
    @ReactiveDataSource("inventory")
    ReactiveCacheFactory inventory(State state) {
        state.inventoryFactories++;
        return new BookFactory(state.books);
    }

    @Produces
    CacheAbandonedCallback globalCallback(State state) {
        return (prop, reason) -> state.globalAbandoned++;
    }

    @Produces
    @ReactiveDataSource("inventory")
    CacheAbandonedCallback inventoryCallback(State state) {
        return (prop, reason) -> state.inventoryAbandoned++;
    }

    @Produces
    @ReactiveDataSource("inventory")
    ReactiveCacheInvalidator inventorySink(State state, @ReactiveDataSource("inventory") ReactiveJSqlClient client) {
        // Resolving this dependent producer while constructing the flusher would create a CDI cycle.
        if (!"inventory".equals(client.getCaches().getDataSource()))
            throw new IllegalStateException("Wrong data source");
        return () -> {
            state.inventoryEvictions++;
            return CompletableFuture.completedFuture(null);
        };
    }
}
