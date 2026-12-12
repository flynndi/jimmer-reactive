package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerConfigValidator;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerDataSourceRuntimeConfig;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.meta.QuarkusMetaStringResolver;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.quarkus.runtime.configuration.ConfigurationException;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import java.util.Objects;
import java.util.Set;

public final class JimmerMetadataBeans {
    private JimmerMetadataBeans() {}

    public static void configure(
            SqlClientBeans beans, ReactiveJSqlClient.Builder builder, JimmerDataSourceRuntimeConfig config
    ) {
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
        var configured = config.dialect();
        if (configured.isEmpty()) {
            return Objects.requireNonNullElseGet(beans.optional(Dialect.class), VertxPostgresDialect::new);
        }
        if (PostgresDialect.class.getName().equals(configured.get())) {
            return new VertxPostgresDialect();
        }
        try {
            return Class.forName(configured.get(), false, Thread.currentThread().getContextClassLoader())
                    .asSubclass(Dialect.class).getConstructor().newInstance();
        } catch (ReflectiveOperationException | ClassCastException | LinkageError ex) {
            var key = JimmerConfigValidator.property(beans.dataSourceName(), "dialect");
            throw new ConfigurationException(key + " cannot instantiate " + configured.get(), ex, Set.of(key));
        }
    }
}
