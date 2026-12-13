package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;

import io.quarkus.arc.Unremovable;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.reactive.transaction.runtime.ReactiveResource;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.sqlclient.Pool;

abstract class TransactionResourceTestApp implements ReactiveResource {

    static QuarkusExtensionTest withResource(Class<? extends ReactiveResource> resource) {
        return new QuarkusExtensionTest()
                .withApplicationRoot(jar -> jar.addClasses(TransactionResourceTestApp.class, Boundary.class, resource))
                .addBuildChainCustomizer(chain -> chain.addBuildStep(context -> context.produce(
                        new ReactiveDataSourceBuildItem(DataSourceUtil.DEFAULT_DATASOURCE_NAME,
                                DatabaseKind.POSTGRESQL, true, Optional.empty(), false)))
                        .produces(ReactiveDataSourceBuildItem.class).build());
    }

    static void assertConflict(Throwable failure, String message, Class<?> resource) {
        assertTrue(failure.getMessage().contains(message), failure::toString);
        assertTrue(failure.getMessage().contains(resource.getName()), failure::toString);
    }

    @Singleton
    @Unremovable
    static class Boundary {
        @Produces
        Pool pool() {
            throw new AssertionError("Transaction resource selection must not create a pool");
        }

        @Transactional
        Uni<Void> run() {
            return Uni.createFrom().voidItem();
        }
    }

    @Override
    public Uni<Void> beforeCommit(Context context) {
        throw new AssertionError("Unexpected transaction resource");
    }

    @Override
    public Uni<Void> afterCommit(Context context) {
        throw new AssertionError("Unexpected transaction resource");
    }
}
