package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.inject.Singleton;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.fail;

class TransactionResourceOverrideTest {

    @RegisterExtension
    static final QuarkusExtensionTest app = TransactionResourceTestApp.withResource(OtherResource.class)
            .assertException(ex -> TransactionResourceTestApp.assertConflict(
                    ex, "The default ReactiveResource resolves to", OtherResource.class));

    @Test
    void rejectsAResourceThatWouldReplaceTransactionCleanup() {
        fail("Expected deployment failure");
    }

    @Singleton
    static class OtherResource extends TransactionResourceTestApp {}
}
