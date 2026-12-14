package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import java.util.Objects;
import java.util.Set;

import org.babyfish.jimmer.sql.dialect.*;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerConfigValidator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerDataSourceRuntimeConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.meta.QuarkusMetaStringResolver;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveSqlClientConfig;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.quarkus.runtime.configuration.ConfigurationException;

public final class JimmerMetadataBeans {
    private JimmerMetadataBeans() {
    }

    public static void configure(
            SqlClientBeans beans, ReactiveJSqlClient.Builder builder, JimmerDataSourceRuntimeConfig config,
            DatabaseProduct product, String version) {
        var entities = beans.optional(EntityManager.class);
        if (entities != null) {
            builder.setEntityManager(entities);
        }
        var schema = beans.optional(DatabaseSchemaStrategy.class);
        if (schema != null) {
            builder.setDatabaseSchemaStrategy(schema);
        }
        var naming = beans.optional(DatabaseNamingStrategy.class);
        if (naming != null) {
            builder.setDatabaseNamingStrategy(naming);
        }
        builder.setMetaStringResolver(Objects.requireNonNullElse(
                beans.optional(MetaStringResolver.class), QuarkusMetaStringResolver.INSTANCE));
        builder.setDialect(dialect(beans, config, product, version));
    }

    private static Dialect dialect(
            SqlClientBeans beans, JimmerDataSourceRuntimeConfig config, DatabaseProduct product, String version) {
        var configured = config.dialect().orElse(null);
        try {
            return ReactiveSqlClientConfig.resolveDialect(configured, Thread.currentThread().getContextClassLoader(),
                    () -> beans.optional(Dialect.class), VertxPostgresDialect::new,
                    () -> defaultDialect(product, version.strip()));
        } catch (ReflectiveOperationException | ClassCastException | LinkageError ex) {
            var key = JimmerConfigValidator.property(beans.dataSourceName(), "dialect");
            throw new ConfigurationException(key + " cannot instantiate " + configured, ex, Set.of(key));
        }
    }

    // Match quarkus-jimmer's DialectResolver using only the version specified on this data source.
    private static Dialect defaultDialect(DatabaseProduct product, String version) {
        return switch (product) {
            case POSTGRESQL -> new VertxPostgresDialect();
            case MYSQL -> version.equals("5") || version.startsWith("5.") ? new MySql5Dialect() : new MySqlDialect();
            case MARIADB -> mariaDbDialect(version);
            case SQL_SERVER -> new SqlServerDialect();
            case ORACLE -> new OracleDialect();
            default -> throw new IllegalArgumentException("Unsupported Quarkus reactive database " + product);
        };
    }

    private static MariaDbDialect mariaDbDialect(String version) {
        if (!version.isEmpty()) {
            String[] parts = version.split("\\.", 3);
            try {
                return new MariaDbDialect(Integer.parseInt(parts[0]), parts.length > 1 ? Integer.parseInt(parts[1]) : 0);
            } catch (NumberFormatException ignored) {
                // Unknown versions only support the baseline locking syntax.
            }
        }
        return new MariaDbDialect();
    }
}
