package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.runtime.util.ExceptionUtil;
import io.quarkus.test.QuarkusExtensionTest;

class DatabaseValidationStartupTest {
    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClass(StartupTestPools.class))
            .addBuildChainCustomizer(chain -> chain.addBuildStep(context -> {
                for (var name : List.of(DataSourceUtil.DEFAULT_DATASOURCE_NAME, "inventory", "paused")) {
                    boolean primary = DataSourceUtil.isDefault(name);
                    context.produce(new ReactiveDataSourceBuildItem(name,
                            primary ? DatabaseKind.POSTGRESQL : DatabaseKind.MYSQL, primary, Optional.empty(), false));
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
}
