package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Reserve;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveResource;
import io.quarkus.reactive.transaction.runtime.ReactiveResource;
import io.quarkus.test.QuarkusExtensionTest;

class TransactionResourcePriorityTest {

    @RegisterExtension
    static final QuarkusExtensionTest app = TransactionResourceTestApp.withResource(OtherResource.class);

    @Inject
    Instance<ReactiveResource> resources;

    @Test
    void resolvesJimmerWhenTheSecondReserveHasLowerPriority() {
        assertInstanceOf(JimmerReactiveResource.class, resources.get());
    }

    @Singleton
    @Reserve
    @Priority(-1)
    static class OtherResource extends TransactionResourceTestApp {
    }
}
