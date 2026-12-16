package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.babyfish.jimmer.jackson.v3.ImmutableModuleV3;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.quarkus.test.QuarkusExtensionTest;
import tools.jackson.databind.json.JsonMapper;

class DisabledKotlinTest {

    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .overrideConfigKey("quarkus.datasource.reactive", "false")
            .overrideConfigKey("quarkus.jimmer-reactive.enabled", "false")
            .overrideConfigKey("quarkus.jimmer-reactive.language", "kotlin");

    @Inject
    Instance<ReactiveJSqlClient> clients;

    @Inject
    JsonMapper mapper;

    @Test
    void startsWithoutKotlinWhenTheExtensionIsDisabled() {
        assertTrue(clients.isUnsatisfied());
        assertFalse(mapper.registeredModules().stream()
                .anyMatch(module -> ImmutableModuleV3.MODULE_ID.equals(module.getRegistrationId())));
    }
}
