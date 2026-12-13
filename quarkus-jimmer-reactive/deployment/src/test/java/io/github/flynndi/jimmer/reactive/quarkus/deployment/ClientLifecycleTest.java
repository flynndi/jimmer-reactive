package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static io.github.flynndi.jimmer.reactive.quarkus.deployment.ClientLifecycleEvents.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Optional;

import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Typed;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.di.ReactiveLogicalDeletedValueGeneratorProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.runtime.util.ExceptionUtil;
import io.quarkus.test.QuarkusExtensionTest;
import io.vertx.sqlclient.Pool;

class ClientLifecycleTest {
    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Services.class, Ids.class, Shared.class))
            .addBuildChainCustomizer(chain -> chain.addBuildStep(context -> context.produce(
                    new ReactiveDataSourceBuildItem(DataSourceUtil.DEFAULT_DATASOURCE_NAME,
                            DatabaseKind.POSTGRESQL, true, Optional.empty(), false)))
                    .produces(ReactiveDataSourceBuildItem.class).build())
            .setAllowTestClassOutsideDeployment(true)
            .setAfterUndeployListener(() -> {
                assertEquals(3, created.get());
                assertEquals(List.of(1, 2, 3), released);
                assertEquals(1, sharedReleased.get());
            });

    @Inject
    Instance<ReactiveJSqlClient> clients;
    @Inject
    Shared shared;

    @Test
    void releasesOnlyOwnedProvidersOnFailureExplicitDestructionAndShutdown() {
        shared.initialize();
        var failure = assertThrows(RuntimeException.class, clients::get);
        assertEquals("executor failed", ExceptionUtil.getRootCause(failure).getMessage());
        assertEquals(List.of(1), released);
        assertEquals(0, sharedReleased.get());

        var client = clients.get();
        assertSame(client, clients.get());
        assertEquals(List.of(1), released);
        clients.destroy(client);
        assertEquals(List.of(1, 2), released);
        assertEquals(0, sharedReleased.get());

        assertNotSame(client, clients.get());
        assertEquals(List.of(1, 2), released);
    }

    @Dependent
    static class Ids implements ReactiveUserIdGeneratorProvider {
        private final int id = created.incrementAndGet();

        @PreDestroy
        void close() {
            released.add(id);
        }
    }

    @ApplicationScoped
    @Typed(Shared.class)
    static class Shared implements ReactiveLogicalDeletedValueGeneratorProvider {
        void initialize() {
        } // Materialize the normal-scoped bean behind its CDI proxy.

        @PreDestroy
        void close() {
            sharedReleased.incrementAndGet();
        }
    }

    @Singleton
    static class Services {
        private boolean first = true;

        // Destroying the dependent producer must not destroy the application proxy it returned.
        @Produces
        ReactiveLogicalDeletedValueGeneratorProvider deletion(Shared shared) {
            return shared;
        }

        @Produces
        @ApplicationScoped
        Pool pool() {
            throw new AssertionError("Client construction must not access the database");
        }

        @Produces
        ReactiveExecutor executor() {
            if (first) {
                first = false;
                throw new IllegalStateException("executor failed");
            }
            return ReactiveExecutor.DEFAULT;
        }
    }
}
