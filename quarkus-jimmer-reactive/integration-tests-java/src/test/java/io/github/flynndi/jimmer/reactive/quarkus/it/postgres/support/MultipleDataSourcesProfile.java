package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support;

import java.util.Map;

import jakarta.enterprise.inject.Produces;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.vertx.sqlclient.Pool;

public class MultipleDataSourcesProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.ofEntries(
                Map.entry("quarkus.datasource.\"inventory\".db-kind", "postgresql"),
                Map.entry("quarkus.datasource.\"inventory\".reactive.max-size", "1"),
                Map.entry("quarkus.jimmer-reactive.<default>.default-batch-size", "7"),
                Map.entry("quarkus.jimmer-reactive.\"inventory\".default-batch-size", "13"),
                Map.entry("quarkus.datasource.\"custom\".db-kind", "postgresql"),
                Map.entry("quarkus.datasource.\"custom\".reactive.url", "${quarkus.datasource.<default>.reactive.url}"),
                Map.entry("quarkus.datasource.\"paused\".db-kind", "postgresql"),
                Map.entry("quarkus.datasource.\"paused\".reactive.url", "${quarkus.datasource.<default>.reactive.url}"),
                Map.entry("quarkus.jimmer-reactive.\"paused\".active", "false"),
                Map.entry("quarkus.jimmer-reactive.\"paused\".default-batch-size", "0"),
                Map.entry("quarkus.datasource.\"offline\".db-kind", "postgresql"),
                Map.entry("quarkus.datasource.\"offline\".devservices.enabled", "false"),
                Map.entry("quarkus.datasource.\"offline\".active", "false"));
    }

    @Produces
    @ReactiveDataSource("inventory")
    ReactiveCustomizer replica(Pool defaultPool) {
        // A managed client must keep using the named transactional pool, including its first read.
        return builder -> builder.setDefaultListBatchSize(9)
                .setSlaveConnectionManager(VertxReactiveConnection.manager(defaultPool));
    }

    @Produces
    @ReactiveDataSource("custom")
    ReactiveJSqlClient customClient(@ReactiveDataSource("inventory") ReactiveJSqlClient inventory) {
        return inventory;
    }
}
