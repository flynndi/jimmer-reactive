package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import java.util.Objects;
import java.util.Set;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerConfigValidator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerDataSourceRuntimeConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.meta.QuarkusMetaStringResolver;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveSqlClientConfig;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.quarkus.runtime.configuration.ConfigurationException;

public final class JimmerMetadataBeans {
    private JimmerMetadataBeans() {
    }

    public static void configure(
            SqlClientBeans beans, ReactiveJSqlClient.Builder builder, JimmerDataSourceRuntimeConfig config) {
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
        builder.setDialect(dialect(beans, config));
    }

    private static Dialect dialect(SqlClientBeans beans, JimmerDataSourceRuntimeConfig config) {
        var configured = config.dialect().orElse(null);
        try {
            return ReactiveSqlClientConfig.resolveDialect(configured, Thread.currentThread().getContextClassLoader(),
                    () -> beans.optional(Dialect.class), VertxPostgresDialect::new);
        } catch (ReflectiveOperationException | ClassCastException | LinkageError ex) {
            var key = JimmerConfigValidator.property(beans.dataSourceName(), "dialect");
            throw new ConfigurationException(key + " cannot instantiate " + configured, ex, Set.of(key));
        }
    }
}
