package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.quarkus.test.QuarkusExtensionTest;

class DisabledKotlinTest {

    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .overrideConfigKey("quarkus.datasource.reactive", "false")
            .overrideConfigKey("quarkus.jimmer-reactive.enabled", "false")
            .overrideConfigKey("quarkus.jimmer-reactive.language", "kotlin");

    @Inject
    Instance<ReactiveJSqlClient> clients;

    @Test
    void startsWithoutKotlinWhenTheExtensionIsDisabled() {
        assertTrue(clients.isUnsatisfied());
    }
}
