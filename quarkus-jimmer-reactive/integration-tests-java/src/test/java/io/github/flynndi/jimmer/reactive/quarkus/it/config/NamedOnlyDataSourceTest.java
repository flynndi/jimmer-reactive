package io.github.flynndi.jimmer.reactive.quarkus.it.config;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;

@QuarkusTest
@TestProfile(NamedOnlyDataSourceTest.NamedOnly.class)
class NamedOnlyDataSourceTest {

    public static class NamedOnly implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.<default>.reactive", "false",
                    "quarkus.datasource.<default>.devservices.enabled", "false",
                    "quarkus.datasource.\"inventory\".db-kind", "postgresql");
        }
    }

    @Inject
    Instance<ReactiveJSqlClient> defaultClient;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("roles")
    Instance<ReactiveJSqlClient> roles;
    @Inject
    Instance<MutinyJSqlClient> defaultMutiny;
    @Inject
    @ReactiveDataSource("inventory")
    Instance<MutinyJSqlClient> inventoryMutiny;

    @Test
    void namedPoolGetsAClientWithJimmerDefaults() {
        assertTrue(roles.isUnsatisfied());
        assertTrue(defaultClient.isUnsatisfied());
        assertTrue(defaultMutiny.isUnsatisfied());
        assertTrue(inventoryMutiny.isResolvable());
        assertEquals(128, ((ReactiveJSqlClientImplementor) inventory).getDefaultBatchSize());
    }
}
