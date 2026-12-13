package io.github.flynndi.jimmer.reactive.quarkus.it;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.arc.InactiveBeanException;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(MultipleDataSourcesTest.Sources.class)
class MultipleDataSourcesTest extends BookTestSupport {

    public static class Sources implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.ofEntries(
                    Map.entry("quarkus.datasource.devservices.db-name", "jr_default"),
                    Map.entry("quarkus.datasource.\"inventory\".db-kind", "postgresql"),
                    Map.entry("quarkus.datasource.\"inventory\".devservices.db-name", "inventory"),
                    Map.entry("quarkus.datasource.\"inventory\".reactive.max-size", "1"),
                    Map.entry("quarkus.jimmer-reactive.default-batch-size", "7"),
                    Map.entry("quarkus.jimmer-reactive.\"inventory\".default-batch-size", "13"),
                    Map.entry("quarkus.datasource.\"custom\".db-kind", "postgresql"),
                    Map.entry("quarkus.datasource.\"custom\".reactive.url", "${quarkus.datasource.reactive.url}"),
                    Map.entry("quarkus.datasource.\"paused\".db-kind", "postgresql"),
                    Map.entry("quarkus.datasource.\"paused\".reactive.url", "${quarkus.datasource.reactive.url}"),
                    Map.entry("quarkus.jimmer-reactive.\"paused\".active", "false"),
                    Map.entry("quarkus.jimmer-reactive.\"paused\".default-batch-size", "0"),
                    Map.entry("quarkus.datasource.\"offline\".db-kind", "postgresql"),
                    Map.entry("quarkus.datasource.\"offline\".devservices.enabled", "false"),
                    Map.entry("quarkus.datasource.\"offline\".active", "false"));
        }

        @Produces
        @ReactiveDataSource("inventory")
        ReactiveCustomizer replica(Pool defaultPool) {
            // A managed client must keep using the named transactional pool, including its first read.
            return builder -> builder.setDefaultListBatchSize(9)
                    .setSlaveConnectionManager(VertxReactiveConnection.manager(defaultPool));
        }

        @Produces
        @ReactiveDataSource("custom")
        ReactiveJSqlClient customClient(@ReactiveDataSource("inventory") ReactiveJSqlClient inventory) {
            return inventory;
        }
    }

    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventoryPool;
    @Inject
    @ReactiveDataSource("paused")
    InjectableInstance<ReactiveJSqlClient> paused;
    @Inject
    @ReactiveDataSource("paused")
    InjectableInstance<Pool> pausedPool;
    @Inject
    @ReactiveDataSource("offline")
    InjectableInstance<ReactiveJSqlClient> offline;
    @Inject
    MutinyJSqlClient mutiny;
    @Inject
    @ReactiveDataSource("inventory")
    MutinyJSqlClient inventoryMutiny;
    @Inject
    @ReactiveDataSource("custom")
    MutinyJSqlClient customMutiny;
    @Inject
    @ReactiveDataSource("paused")
    InjectableInstance<MutinyJSqlClient> pausedMutiny;
    @Inject
    @ReactiveDataSource("offline")
    InjectableInstance<MutinyJSqlClient> offlineMutiny;

    @Test
    void eachClientUsesItsOwnDatabaseAndConfiguration() throws Exception {
        assertNotEquals(databaseName(pool), databaseName(inventoryPool));
        await(inventoryPool.query("create temporary table jimmer_book as " +
                "select 1::bigint as id, 'in stock'::text as name").execute().toCompletionStage());
        try {
            assertEquals("original", await(client.findById(Book.class, 1L)).name());
            assertEquals("in stock", await(inventory.findById(Book.class, 1L)).name());
            assertEquals("original", await(mutiny.findById(Book.class, 1L).subscribeAsCompletionStage()).name());
            assertEquals("in stock", await(inventoryMutiny.findById(Book.class, 1L).subscribeAsCompletionStage()).name());
            assertEquals("in stock", await(customMutiny.findById(Book.class, 1L).subscribeAsCompletionStage()).name());
            assertEquals(7, ((ReactiveJSqlClientImplementor) client).getDefaultBatchSize());
            assertEquals(13, ((ReactiveJSqlClientImplementor) inventory).getDefaultBatchSize());
            assertEquals(9, ((ReactiveJSqlClientImplementor) inventory).getDefaultListBatchSize());
        } finally {
            await(inventoryPool.query("drop table pg_temp.jimmer_book").execute().toCompletionStage());
        }
    }

    @Test
    void clientActivationFollowsItsOwnFlagAndPool() {
        assertTrue(pausedPool.getHandle().getBean().isActive());
        var pausedResult = paused.getHandle().getBean().checkActive();
        assertFalse(pausedResult.value());
        assertTrue(pausedResult.inactiveReason().contains("quarkus.jimmer-reactive.\"paused\".active"));
        assertThrows(InactiveBeanException.class, paused::get);
        assertThrows(InactiveBeanException.class, pausedMutiny::get);
        var offlineResult = offline.getHandle().getBean().checkActive();
        assertFalse(offlineResult.value());
        assertTrue(offlineResult.inactiveReason().contains("offline"));
        assertThrows(InactiveBeanException.class, offlineMutiny::get);
    }

    private static String databaseName(Pool source) throws Exception {
        return await(source.query("select current_database()").execute().toCompletionStage())
                .iterator().next().getString(0);
    }
}
