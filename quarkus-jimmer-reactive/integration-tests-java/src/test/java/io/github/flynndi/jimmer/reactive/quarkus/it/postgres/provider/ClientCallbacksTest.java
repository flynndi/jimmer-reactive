package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.provider;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(ClientCallbacksTest.Callbacks.class)
class ClientCallbacksTest extends BookTestSupport {
    static class Trace {
        final List<String> events = new ArrayList<>();
        ReactiveJSqlClient initialized;
    }

    public static class Callbacks implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.\"inventory\".db-kind", "postgresql",
                    "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                    "quarkus.jimmer-reactive.\"inventory\".default-schema", "pg_temp",
                    "quarkus.jimmer-reactive.\"inventory\".default-batch-size", "7",
                    "quarkus.jimmer-reactive.\"inventory\".transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.\"inventory\".transaction-cache.flush-interval", "1h");
        }

        @Produces
        @Singleton
        Trace trace() {
            return new Trace();
        }

        @Produces
        @ReactiveDataSource("inventory")
        ReactiveCacheInvalidator sink() {
            return () -> CompletableFuture.completedFuture(null);
        }

        @Produces
        @ReactiveDataSource("inventory")
        Dialect dialect(Trace trace) {
            trace.events.add("dialect");
            return new VertxPostgresDialect();
        }

        @Produces
        @ReactiveDataSource("inventory")
        Consumer<ReactiveJSqlClient.Builder> configure(Trace trace) {
            return builder -> {
                trace.events.add("consumer:" + builder.getDefaultBatchSize());
                builder.setDefaultBatchSize(11);
            };
        }

        @Produces
        @ReactiveDataSource("inventory")
        ReactiveCustomizer customize(Trace trace) {
            return builder -> {
                trace.events.add("customize:" + builder.getDefaultBatchSize());
                builder.setDefaultBatchSize(13).setTransactionCacheOperator(null)
                        .setConnectionManager(ReactiveConnectionManager.of(
                                () -> {
                                    throw new AssertionError("Managed pool replaced");
                                },
                                connection -> CompletableFuture.completedFuture(null)));
            };
        }

        @Produces
        @ReactiveDataSource("inventory")
        ReactiveInitializer initialize(Trace trace) {
            return client -> {
                trace.initialized = client;
                trace.events.add("initialize:" + ((ReactiveJSqlClientImplementor) client).getDefaultBatchSize());
            };
        }
    }

    @Inject
    Trace trace;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    Pool stock;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveCacheFlusher flusher;

    @Test
    void customizesOnlyInventoryAndPreservesItsManagedResources() throws Exception {
        assertEquals(List.of("dialect", "consumer:7", "customize:11", "initialize:13"), trace.events);
        assertSame(inventory, trace.initialized);
        assertSame(flusher.operator(), ((ReactiveJSqlClientImplementor) inventory).getTransactionCacheOperator());
        assertEquals(128, ((ReactiveJSqlClientImplementor) client).getDefaultBatchSize());
        await(stock.query("create temporary table jimmer_book as select 1::bigint as id, 'stock'::text as name")
                .execute().toCompletionStage());
        try {
            assertEquals("stock", await(inventory.findById(TempBook.class, 1L)).name());
            assertEquals("original", await(client.findById(TempBook.class, 1L)).name());
        } finally {
            await(stock.query("drop table pg_temp.jimmer_book").execute().toCompletionStage());
        }
    }
}
