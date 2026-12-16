package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import jakarta.annotation.Priority;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;

import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.runtime.DatabaseValidationMode;
import org.jboss.logging.Logger;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.ReactiveDatabaseValidators;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.runtime.configuration.ConfigurationException;

@Singleton
public class JimmerConfigValidator {

    private static final Logger LOG = Logger.getLogger(JimmerConfigValidator.class);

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
        validateRuntime(config, clients);
    }

    /** Validate active client settings and, if requested, wait for schema checks on the lifecycle thread. */
    public static void validateRuntime(JimmerReactiveConfig config, InjectableInstance<ReactiveJSqlClient> clients) {
        var problems = new LinkedHashMap<String, String>();
        var active = new LinkedHashMap<String, Supplier<ReactiveJSqlClient>>();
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
            if (config.databaseValidationMode() != DatabaseValidationMode.NONE) {
                active.put(name, handle::get);
            }
        }
        if (!problems.isEmpty()) {
            String message = problems.entrySet().stream().map(entry -> entry.getKey() + " " + entry.getValue())
                    .collect(Collectors.joining("\n"));
            throw new ConfigurationException(message, Set.copyOf(problems.keySet()));
        }
        if (!active.isEmpty()) {
            validateDatabases(config.databaseValidationMode(), active);
        }
    }

    private static void validateDatabases(DatabaseValidationMode mode,
            Map<String, Supplier<ReactiveJSqlClient>> active) {
        var failures = new StringJoiner("\n");
        for (var entry : active.entrySet()) {
            var client = entry.getValue().get();
            var pool = ReactiveDataSourceUtil.dataSourceInstance(entry.getKey()).get();
            try {
                // Wait on the lifecycle thread. Release each lease before the cache schema is initialized.
                pool.withConnection(connection -> ReactiveDatabaseValidators.validate(client, connection)).await();
            } catch (RuntimeException ex) {
                failures.add("Jimmer data source '" + entry.getKey() + "': " + ex);
            }
        }
        if (failures.length() != 0) {
            if (mode == DatabaseValidationMode.ERROR) {
                throw new ConfigurationException(failures.toString());
            }
            LOG.warn(failures.toString());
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
        if (config.maxJoinFetchDepth().orElse(0) < 0) {
            problems.put(property(name, "max-join-fetch-depth"), "must be at least 0");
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
