package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import java.time.ZoneId;

import org.babyfish.jimmer.sql.dialect.*;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.PropScalarProviderFactory;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.springframework.util.StringUtils;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveSqlClientConfig;

final class JimmerMetadataBeans {

    private JimmerMetadataBeans() {
    }

    static void configure(
            SqlClientBeans beans, ReactiveJSqlClient.Builder builder, JimmerReactiveProperties config, R2dbcDriver driver) {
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
                .setDialect(dialect(beans, config.dialect(), driver));
        beans.matching(ScalarProvider.class).forEach(builder::addScalarProvider);
        beans.matching(PropScalarProviderFactory.class).forEach(builder::addPropScalarProviderFactory);
        JimmerJsonBeans.configure(beans, builder);
    }

    private static Dialect dialect(SqlClientBeans beans, String configured, R2dbcDriver driver) {
        try {
            return ReactiveSqlClientConfig.resolveDialect(configured, beans.classLoader(),
                    () -> beans.optional(Dialect.class), R2dbcPostgresDialect::new, () -> switch (driver) {
                        case POSTGRESQL -> new R2dbcPostgresDialect();
                        case MYSQL -> new MySqlDialect();
                        case MARIADB -> new MariaDbDialect();
                        case SQL_SERVER -> new SqlServerDialect();
                        case ORACLE -> new OracleDialect();
                        case H2 -> new H2Dialect();
                    });
        } catch (ReflectiveOperationException | ClassCastException | LinkageError ex) {
            throw new IllegalArgumentException("jimmer.reactive.dialect cannot instantiate " + configured, ex);
        }
    }
}
