package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.config;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.runtime.DatabaseValidationMode;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerConfigValidator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerDataSourceRuntimeConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveConfig;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(DatabaseValidationTest.Sources.class)
class DatabaseValidationTest {

    public static class Sources implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.jimmer-reactive.database-validation-mode", "WARNING",
                    "quarkus.jimmer-reactive.<default>.transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.<default>.transaction-cache.flush-interval", "1h",
                    "quarkus.jimmer-reactive.<default>.default-schema", "pg_temp",
                    "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                    "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                    "quarkus.datasource.\"paused\".db-kind", "postgresql",
                    "quarkus.datasource.\"paused\".reactive.url", "${quarkus.datasource.<default>.reactive.url}",
                    "quarkus.jimmer-reactive.\"paused\".active", "false");
        }

        @Produces
        @Singleton
        EntityManager entities() {
            return new EntityManager(TempBook.class);
        }

        @Produces
        ReactiveCacheInvalidator sink() {
            return () -> CompletableFuture.completedFuture(null);
        }
    }

    @Inject
    JimmerReactiveConfig config;
    @Inject
    @Any
    InjectableInstance<ReactiveJSqlClient> clients;
    @Inject
    Pool defaults;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventory;

    @Test
    void warningReleasesPoolBeforeCacheInitializationAndErrorIdentifiesOnlyTheBrokenSource() throws Exception {
        assertEquals(DatabaseValidationMode.WARNING, config.databaseValidationMode());
        // Both tables were missing during real startup. The same one-slot pool is now usable by the cache.
        execute(defaults, "select 1 from pg_temp." + ReactiveTransactionCacheOperator.TABLE_NAME);
        var missingTables = assertThrows(ConfigurationException.class, this::validateStrictly);
        assertTrue(missingTables.getMessage().contains("Missing table pg_temp.jimmer_book"), missingTables::getMessage);
        assertTrue(missingTables.getMessage().contains("'<default>'"));
        assertTrue(missingTables.getMessage().contains("'inventory'"));
        assertFalse(missingTables.getMessage().contains("paused"));

        execute(defaults, "create temporary table jimmer_book(id bigint primary key, name text not null)");
        execute(inventory, "create temporary table jimmer_book(id bigint primary key)");
        assertMissingName("inventory", DataSourceUtil.DEFAULT_DATASOURCE_NAME);
        execute(inventory, "alter table pg_temp.jimmer_book add column name text not null");
        execute(defaults, "alter table pg_temp.jimmer_book drop column name");
        assertMissingName(DataSourceUtil.DEFAULT_DATASOURCE_NAME, "inventory");
        execute(defaults, "alter table pg_temp.jimmer_book add column name text not null");
        validateStrictly();
    }

    private void assertMissingName(String failed, String healthy) {
        var failure = assertThrows(ConfigurationException.class, this::validateStrictly);
        assertTrue(failure.getMessage().contains("'" + failed + "'"), failure::getMessage);
        assertFalse(failure.getMessage().contains("'" + healthy + "'"));
        assertTrue(failure.getMessage().contains("TempBook.name: Missing column"), failure::getMessage);
        assertTrue(failure.getMessage().contains("jimmer_book"));
    }

    private void validateStrictly() {
        JimmerConfigValidator.validateRuntime(new JimmerReactiveConfig() {
            @Override
            public DatabaseValidationMode databaseValidationMode() {
                return DatabaseValidationMode.ERROR;
            }

            @Override
            public Map<String, JimmerDataSourceRuntimeConfig> dataSources() {
                return config.dataSources();
            }
        }, clients);
    }

    private static void execute(Pool pool, String sql) throws Exception {
        pool.query(sql).execute().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
}
