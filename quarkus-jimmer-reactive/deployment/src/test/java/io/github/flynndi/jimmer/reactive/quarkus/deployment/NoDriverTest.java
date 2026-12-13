package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.reactive.transaction.runtime.ReactiveResource;
import io.quarkus.test.QuarkusExtensionTest;

class NoDriverTest {

    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .overrideConfigKey("quarkus.datasource.reactive", "false");

    @Inject
    Instance<ReactiveJSqlClient> clients;

    @Inject
    Instance<MutinyJSqlClient> mutinyClients;

    @Inject
    Instance<ReactiveResource> resources;

    @Test
    void startsWithoutInstallingADatabaseDriver() {
        assertTrue(clients.isUnsatisfied());
        assertTrue(mutinyClients.isUnsatisfied());
        assertTrue(resources.isUnsatisfied());
    }
}
