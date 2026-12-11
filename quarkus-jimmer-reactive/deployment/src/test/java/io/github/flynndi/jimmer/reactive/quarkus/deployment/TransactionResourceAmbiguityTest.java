package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Reserve;
import jakarta.inject.Singleton;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.fail;

class TransactionResourceAmbiguityTest {

    @RegisterExtension
    static final QuarkusExtensionTest app = TransactionResourceTestApp.withResource(OtherResource.class)
            .assertException(ex -> TransactionResourceTestApp.assertConflict(
                    ex, "Ambiguous default ReactiveResource beans", OtherResource.class));

    @Test
    void rejectsEqualPriorityResourcesAtStartup() {
        fail("Expected deployment failure");
    }

    @Singleton
    @Reserve
    @Priority(0)
    static class OtherResource extends TransactionResourceTestApp {}
}
