package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Optional;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.runtime.util.ExceptionUtil;
import io.quarkus.test.QuarkusExtensionTest;
import io.vertx.sqlclient.Pool;

class DatabaseValidationStartupTest {
    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClass(Pools.class))
            .addBuildChainCustomizer(chain -> chain.addBuildStep(context -> {
                for (var name : List.of(DataSourceUtil.DEFAULT_DATASOURCE_NAME, "inventory", "paused")) {
                    context.produce(new ReactiveDataSourceBuildItem(name, DatabaseKind.POSTGRESQL,
                            DataSourceUtil.isDefault(name), Optional.empty(), false));
                }
            }).produces(ReactiveDataSourceBuildItem.class).build())
            .overrideConfigKey("quarkus.jimmer-reactive.database-validation-mode", "ERROR")
            .overrideConfigKey("quarkus.jimmer-reactive.\"paused\".active", "false")
            .assertException(failure -> {
                var cause = ExceptionUtil.getRootCause(failure);
                assertEquals(ConfigurationException.class.getName(), cause.getClass().getName(), failure::toString);
                assertTrue(cause.getMessage().contains("default unavailable"), cause::getMessage);
                assertTrue(cause.getMessage().contains("inventory unavailable"), cause::getMessage);
                assertFalse(cause.getMessage().contains("paused"), cause::getMessage);
            });

    @Test
    void errorModeFailsStartupAfterCheckingEveryActivePool() {
        fail("Expected schema validation failure");
    }

    @Singleton
    static class Pools {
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
}
