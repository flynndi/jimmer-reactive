package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import java.time.ZoneId;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.PropScalarProviderFactory;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.springframework.util.StringUtils;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveSqlClientConfig;

final class JimmerMetadataBeans {

    private JimmerMetadataBeans() {
    }

    static void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder, JimmerReactiveProperties config) {
        var entities = beans.optional(EntityManager.class);
        if (entities != null)
            builder.setEntityManager(entities);
        var schema = beans.optional(DatabaseSchemaStrategy.class);
        if (schema == null && StringUtils.hasText(config.defaultSchema())) {
            schema = new DefaultDatabaseSchemaStrategy(config.defaultSchema());
        }
        var zone = beans.optional(ZoneId.class);
        builder.setDatabaseSchemaStrategy(schema)
                .setDatabaseNamingStrategy(beans.optional(DatabaseNamingStrategy.class))
                .setMetaStringResolver(beans.metaStringResolver())
                .setZoneId(zone != null ? zone : config.zoneId())
                .setDialect(dialect(beans, config.dialect()));
        beans.matching(ScalarProvider.class).forEach(builder::addScalarProvider);
        beans.matching(PropScalarProviderFactory.class).forEach(builder::addPropScalarProviderFactory);
        JimmerJsonBeans.configure(beans, builder);
    }

    private static Dialect dialect(SqlClientBeans beans, String configured) {
        try {
            return ReactiveSqlClientConfig.resolveDialect(configured, beans.classLoader(),
                    () -> beans.optional(Dialect.class), R2dbcPostgresDialect::new);
        } catch (ReflectiveOperationException | ClassCastException | LinkageError ex) {
            throw new IllegalArgumentException("jimmer.reactive.dialect cannot instantiate " + configured, ex);
        }
    }
}
