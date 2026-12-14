package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.runtime.util.ExceptionUtil;
import io.quarkus.test.QuarkusExtensionTest;

class TransactionCacheStartupTest {

    private static final String INVENTORY = "quarkus.jimmer-reactive.\"inventory\".";

    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            // Both pool producers throw on first use, including any attempt to initialize a log table.
            .withApplicationRoot(jar -> jar.addClasses(StartupTestPools.class, Targets.class))
            .addBuildChainCustomizer(chain -> chain.addBuildStep(context -> {
                context.produce(new ReactiveDataSourceBuildItem(DataSourceUtil.DEFAULT_DATASOURCE_NAME,
                        DatabaseKind.POSTGRESQL, true, Optional.empty(), false));
                context.produce(new ReactiveDataSourceBuildItem("inventory",
                        DatabaseKind.MYSQL, false, Optional.empty(), false));
            }).produces(ReactiveDataSourceBuildItem.class).build())
            .overrideConfigKey("quarkus.jimmer-reactive.transaction-cache.enabled", "true")
            .overrideConfigKey(INVENTORY + "transaction-cache.enabled", "true")
            .overrideConfigKey(INVENTORY + "dialect", PostgresDialect.class.getName())
            .assertException(failure -> {
                var cause = ExceptionUtil.getRootCause(failure);
                assertEquals(ConfigurationException.class.getName(), cause.getClass().getName(), failure::toString);
                assertTrue(cause.getMessage().contains(INVENTORY + "transaction-cache.enabled"), cause::getMessage);
            });

    @Test
    void rejectsMysqlEvenWithAnExplicitPostgresDialectBeforeInitializingEitherLog() {
        fail("Expected transaction cache configuration failure");
    }

    @Singleton
    static class Targets {
        @Produces
        @Default
        @ReactiveDataSource("inventory")
        ReactiveCacheInvalidator invalidator() {
            return () -> CompletableFuture.completedFuture(null);
        }
    }
}
