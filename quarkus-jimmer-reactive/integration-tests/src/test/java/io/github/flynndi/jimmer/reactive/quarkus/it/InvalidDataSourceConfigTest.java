package io.github.flynndi.jimmer.reactive.quarkus.it;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.inject.CreationException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

@QuarkusTest
@TestProfile(InvalidDataSourceConfigTest.InvalidSettings.class)
class InvalidDataSourceConfigTest {

    private static final String PREFIX = "quarkus.jimmer-reactive.\"invalid\".";

    public static class InvalidSettings implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.datasource.reactive", "false",
                    "quarkus.datasource.devservices.enabled", "false",
                    "quarkus.datasource.\"invalid\".db-kind", "postgresql",
                    "quarkus.datasource.\"invalid\".reactive.url", "postgresql://localhost/unused",
                    PREFIX + "default-reference-fetch-type", "AUTO",
                    PREFIX + "default-batch-size", "0",
                    PREFIX + "default-list-batch-size", "-1",
                    PREFIX + "max-command-join-count", "9",
                    PREFIX + "offset-optimizing-threshold", "-1"
            );
        }
    }

    @Inject @ReactiveDataSource("invalid") InjectableInstance<ReactiveJSqlClient> invalid;

    @Test
    void reportsEachInvalidPropertyForTheNamedClient() {
        var creation = assertThrows(CreationException.class, invalid::get);
        var error = assertInstanceOf(ConfigurationException.class, creation.getCause());
        assertEquals(Set.of(PREFIX + "default-reference-fetch-type", PREFIX + "default-batch-size",
                PREFIX + "default-list-batch-size", PREFIX + "max-command-join-count",
                PREFIX + "offset-optimizing-threshold"), error.getConfigKeys());
    }
}
