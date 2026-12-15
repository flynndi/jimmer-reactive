package io.github.flynndi.jimmer.reactive.quarkus.it;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.reactive.transaction.runtime.ReactiveResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;

@QuarkusTest
@TestProfile(DisabledExtensionTest.Disabled.class)
class DisabledExtensionTest {

    public static class Disabled implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.jimmer-reactive.enabled", "false");
        }
    }

    @Inject
    Instance<ReactiveJSqlClient> clients;
    @Inject
    Instance<MutinyJSqlClient> mutinyClients;
    @Inject
    Instance<ReactiveResource> resources;

    @Test
    void manualClientsCanStillDiscoverEntities() {
        assertTrue(clients.isUnsatisfied());
        assertTrue(mutinyClients.isUnsatisfied());
        assertTrue(resources.isUnsatisfied());
        var types = EntityManager.fromResources(null, null).getAllTypes("");
        assertTrue(types.contains(ImmutableType.get(Book.class)));
        assertFalse(types.contains(ImmutableType.get(DatabaseItem.class)));
    }
}
