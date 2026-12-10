package io.github.flynndi.jimmer.reactive.quarkus.it;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@QuarkusTest
@TestProfile(ReactiveConfigTest.Overrides.class)
class ReactiveConfigTest {

    public static class Overrides implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.jimmer-reactive.max-join-fetch-depth", "0",
                    "quarkus.jimmer-reactive.default-batch-size", "7",
                    "quarkus.jimmer-reactive.default-list-batch-size", "2",
                    "quarkus.jimmer-reactive.in-list-padding-enabled", "true",
                    "quarkus.jimmer-reactive.expanded-in-list-padding-enabled", "true",
                    "quarkus.jimmer-reactive.constraint-violation-translatable", "false"
            );
        }
    }

    @Inject ReactiveJSqlClient client;

    @Test
    void appliesRuntimePropertiesToTheManagedClient() {
        var runtime = assertInstanceOf(ReactiveJSqlClientImplementor.class, client);
        assertEquals(0, runtime.getMaxJoinFetchDepth());
        assertEquals(7, runtime.getDefaultBatchSize());
        assertEquals(2, runtime.getDefaultListBatchSize());
        assertTrue(runtime.isInListPaddingEnabled());
        assertTrue(runtime.isExpandedInListPaddingEnabled());
        assertFalse(runtime.isConstraintViolationTranslatable());
    }
}
