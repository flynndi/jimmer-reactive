package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.runtime.configuration.ConfigurationException;
import jakarta.annotation.Priority;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Singleton
public class JimmerConfigValidator {

    public static String property(String name, String setting) {
        String prefix = "quarkus.jimmer-reactive.";
        if (DataSourceUtil.isDefault(name)) {
            return prefix + setting;
        }
        return prefix + "\"" + name.replace("\\", "\\\\").replace("\"", "\\\"") + "\"." + setting;
    }

    // Validate every managed client before transaction-cache startup can touch a database.
    void validate(@Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE - 1) StartupEvent event,
                  @Any InjectableInstance<ReactiveJSqlClient> clients, JimmerReactiveConfig config) {
        var problems = new LinkedHashMap<String, String>();
        for (var handle : clients.handles()) {
            var bean = handle.getBean();
            if (!bean.isActive()) {
                continue;
            }
            String name = bean.getQualifiers().stream()
                    .filter(ReactiveDataSource.class::isInstance)
                    .map(q -> ((ReactiveDataSource) q).value())
                    .findFirst().orElse(DataSourceUtil.DEFAULT_DATASOURCE_NAME);
            validate(name, config.dataSources().get(name), problems);
        }
        if (!problems.isEmpty()) {
            String message = problems.entrySet().stream().map(entry -> entry.getKey() + " " + entry.getValue())
                    .collect(Collectors.joining("\n"));
            throw new ConfigurationException(message, Set.copyOf(problems.keySet()));
        }
    }

    private static void validate(String name, JimmerDataSourceRuntimeConfig config, Map<String, String> problems) {
        if (config.defaultReferenceFetchType() == ReferenceFetchType.AUTO) {
            problems.put(property(name, "default-reference-fetch-type"), "must not be AUTO");
        }
        if (config.defaultBatchSize().orElse(1) < 1) {
            problems.put(property(name, "default-batch-size"), "must be at least 1");
        }
        if (config.defaultListBatchSize().orElse(1) < 1) {
            problems.put(property(name, "default-list-batch-size"), "must be at least 1");
        }
        if (config.offsetOptimizingThreshold().orElse(0) < 0) {
            problems.put(property(name, "offset-optimizing-threshold"), "must be at least 0");
        }
        if (config.maxCommandJoinCount() < 0 || config.maxCommandJoinCount() > 8) {
            problems.put(property(name, "max-command-join-count"), "must be between 0 and 8");
        }
        if (config.transactionCache().enabled()) {
            if (config.transactionCache().batchSize() < 1) {
                problems.put(property(name, "transaction-cache.batch-size"), "must be at least 1");
            }
            if (config.transactionCache().flushInterval().compareTo(java.time.Duration.ofMillis(1)) < 0) {
                problems.put(property(name, "transaction-cache.flush-interval"), "must be at least one millisecond");
            }
        }
    }
}
