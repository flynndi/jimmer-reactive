package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.runtime.util.ExceptionUtil;
import io.quarkus.test.QuarkusExtensionTest;

class MissingKotlinModuleTest {

    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .overrideConfigKey("quarkus.datasource.reactive", "false")
            .overrideConfigKey("quarkus.jimmer-reactive.language", "KoTlIn")
            .assertException(failure -> {
                var cause = ExceptionUtil.getRootCause(failure);
                assertEquals(ConfigurationException.class.getName(), cause.getClass().getName(), failure::toString);
                assertTrue(cause.getMessage().contains("quarkus.jimmer-reactive.language=kotlin"), cause::getMessage);
                assertTrue(cause.getMessage().contains("io.github.flynndi:jimmer-reactive-sql-kotlin"), cause::getMessage);
            });

    @Test
    void identifiesTheMissingRuntimeDependencyAtBuildTime() {
        fail("Expected a missing Kotlin module configuration error");
    }
}
