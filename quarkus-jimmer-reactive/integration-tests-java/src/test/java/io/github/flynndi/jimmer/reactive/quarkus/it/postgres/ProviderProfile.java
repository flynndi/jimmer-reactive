package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Named;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.runtime.PropScalarProviderFactory;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.quarkus.it.GeneratedEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.GeneratedEntryFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.it.GeneratedEntryProps;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTestProfile;

public class ProviderProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of("quarkus.datasource.\"inventory\".db-kind", "postgresql",
                "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                "quarkus.jimmer-reactive.default-schema", "pg_temp",
                "quarkus.jimmer-reactive.\"inventory\".default-schema", "pg_temp",
                "quarkus.jimmer-reactive.transaction-cache.enabled", "true",
                "quarkus.jimmer-reactive.\"inventory\".transaction-cache.enabled", "true",
                "quarkus.jimmer-reactive.transaction-cache.flush-interval", "1h",
                "quarkus.jimmer-reactive.\"inventory\".transaction-cache.flush-interval", "100ms");
    }

    record EntryIds(long id) implements UserIdGenerator<Long> {
        @Override
        public Long generate(Class<?> type) {
            return id;
        }
    }

    record ArchiveClock(long value) implements LogicalDeletedValueGenerator<Long> {
        @Override
        public Long generate() {
            return value;
        }
    }

    @Produces
    @Named("entryIds")
    UserIdGenerator<Long> ids() {
        return new EntryIds(101);
    }

    @Produces
    @ReactiveDataSource("inventory")
    ReactiveUserIdGeneratorProvider inventoryIds() {
        return new ReactiveUserIdGeneratorProvider() {
            @Override
            public UserIdGenerator<?> get(String ref, ReactiveJSqlClient client) {
                if (!ref.equals("entryIds"))
                    throw new IllegalArgumentException(ref);
                return new EntryIds(202);
            }
        };
    }

    @Produces
    @Named("archiveClock")
    LogicalDeletedValueGenerator<Long> clock() {
        return new ArchiveClock(73L);
    }

    @Produces
    @Named("entryLabel")
    ReactiveTransientResolver<Long, String> labels() {
        return (ids, bound) -> bound.findByIds(GeneratedEntryFetcher.$.name(), ids).thenApply(
                entries -> entries.stream().collect(Collectors.toMap(GeneratedEntry::id, e -> e.name() + "#" + e.id())));
    }

    @Produces
    @ReactiveDataSource("inventory")
    PropScalarProviderFactory inventoryNames() {
        var names = new ScalarProvider<String, String>() {
            @Override
            public String toScalar(String value) {
                return value.substring("I:".length());
            }

            @Override
            public String toSql(String value) {
                return "I:" + value;
            }
        };
        return prop -> GeneratedEntryProps.NAME.unwrap().equals(prop) ? names : null;
    }

    static final class Evictions {
        final AtomicInteger defaults = new AtomicInteger();
        final AtomicInteger inventory = new AtomicInteger();
        final CompletableFuture<Void> retried = new CompletableFuture<>();
    }

    @Produces
    @Singleton
    Evictions evictions() {
        return new Evictions();
    }

    @Produces
    ReactiveCacheInvalidator defaultSink(Evictions evictions) {
        return () -> {
            evictions.defaults.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        };
    }

    @Produces
    @ReactiveDataSource("inventory")
    ReactiveCacheInvalidator inventorySink(Evictions evictions) {
        return () -> {
            if (evictions.inventory.incrementAndGet() == 1) {
                return CompletableFuture.failedFuture(new IllegalStateException("Simulated cache outage"));
            }
            evictions.retried.complete(null);
            return CompletableFuture.completedFuture(null);
        };
    }
}
