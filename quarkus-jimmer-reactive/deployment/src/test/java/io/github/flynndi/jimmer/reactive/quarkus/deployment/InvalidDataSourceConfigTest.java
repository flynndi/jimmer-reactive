package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.datasource.common.runtime.DatabaseKind;
import io.quarkus.gizmo2.Const;
import io.quarkus.gizmo2.desc.MethodDesc;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.datasource.deployment.ReactiveDataSourceBuildUtil;
import io.quarkus.reactive.datasource.spi.ReactiveDataSourceBuildItem;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.runtime.util.ExceptionUtil;
import io.quarkus.test.QuarkusExtensionTest;
import io.vertx.sqlclient.Pool;

class InvalidDataSourceConfigTest {

    private static final String DEFAULT = "quarkus.jimmer-reactive.";
    private static final String INVENTORY = DEFAULT + "\"inventory\".";

    @RegisterExtension
    static final QuarkusExtensionTest app = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClass(Pools.class))
            .addBuildChainCustomizer(chain -> chain.addBuildStep(context -> {
                for (String name : List.of(DataSourceUtil.DEFAULT_DATASOURCE_NAME, "inventory", "paused", "offline")) {
                    context.produce(new ReactiveDataSourceBuildItem(name, DatabaseKind.POSTGRESQL,
                            DataSourceUtil.isDefault(name), Optional.empty(), false));
                }
                context.produce(SyntheticBeanBuildItem.configure(Pool.class)
                        .addQualifier(ReactiveDataSourceBuildUtil.qualifier("offline"))
                        .scope(Singleton.class)
                        .checkActive(g -> {
                            var body = g.checkActiveMethod();
                            body.return_(body.invokeStatic(MethodDesc.of(ActiveResult.class, "inactive",
                                    ActiveResult.class, String.class), Const.of("Test pool is disabled")));
                        })
                        .creator(g -> g.createMethod().throw_(IllegalStateException.class, "Offline pool created"))
                        .done());
            }).produces(ReactiveDataSourceBuildItem.class).produces(SyntheticBeanBuildItem.class).build())
            .overrideConfigKey(DEFAULT + "default-reference-fetch-type", "AUTO")
            .overrideConfigKey(DEFAULT + "default-batch-size", "0")
            .overrideConfigKey(INVENTORY + "default-list-batch-size", "-1")
            .overrideConfigKey(INVENTORY + "max-command-join-count", "9")
            .overrideConfigKey(INVENTORY + "max-join-fetch-depth", "-1")
            .overrideConfigKey(INVENTORY + "offset-optimizing-threshold", "-1")
            .overrideConfigKey(DEFAULT + "\"paused\".active", "false")
            .overrideConfigKey(DEFAULT + "\"paused\".default-batch-size", "0")
            .overrideConfigKey(DEFAULT + "\"offline\".default-batch-size", "0")
            .assertException(failure -> {
                var cause = ExceptionUtil.getRootCause(failure);
                assertEquals(ConfigurationException.class.getName(), cause.getClass().getName(), failure::toString);
                var expected = Set.of(DEFAULT + "default-reference-fetch-type", DEFAULT + "default-batch-size",
                        INVENTORY + "default-list-batch-size", INVENTORY + "max-command-join-count",
                        INVENTORY + "max-join-fetch-depth", INVENTORY + "offset-optimizing-threshold");
                // QuarkusExtensionTest reconstructs exceptions across loaders with just the message and cause.
                assertEquals(expected, cause.getMessage().lines()
                        .map(line -> line.split(" ", 2)[0])
                        .collect(java.util.stream.Collectors.toSet()), cause::getMessage);
            });

    @Test
    void reportsAllActiveClientsAtStartupWithoutCreatingAnyPool() {
        fail("Expected configuration failure at startup");
    }

    @Singleton
    static class Pools {
        @Produces
        Pool defaults() {
            throw new AssertionError("Default pool created");
        }

        @Produces
        @ReactiveDataSource("inventory")
        Pool inventory() {
            throw new AssertionError("Inventory pool created");
        }

        @Produces
        @ReactiveDataSource("paused")
        Pool paused() {
            throw new AssertionError("Paused pool created");
        }
    }
}
