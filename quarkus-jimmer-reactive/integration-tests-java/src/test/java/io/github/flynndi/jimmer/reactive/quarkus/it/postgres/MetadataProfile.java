package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import java.util.Map;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PaginationContext;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import io.github.flynndi.jimmer.reactive.quarkus.it.MappedEntry;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTestProfile;

public class MetadataProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(
                "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                "quarkus.jimmer-reactive.default-schema", "jr_catalog",
                "quarkus.jimmer-reactive.\"inventory\".default-schema", "unused",
                "quarkus.jimmer-reactive.dialect", ConfiguredDialect.class.getName(),
                "mapping.table", "catalog_entry");
    }

    @Produces
    @Singleton
    EntityManager entities() {
        return new EntityManager(MappedEntry.class);
    }

    @Produces
    @ReactiveDataSource("inventory")
    DatabaseSchemaStrategy schema() {
        return new DefaultDatabaseSchemaStrategy("jr_inventory");
    }

    @Produces
    @ReactiveDataSource("inventory")
    DatabaseNamingStrategy naming() {
        return new DefaultDatabaseNamingStrategy(true) {
            @Override
            public String columnName(ImmutableProp prop) {
                return "stock_" + super.columnName(prop);
            }
        };
    }

    @Produces
    @ReactiveDataSource("inventory")
    MetaStringResolver tableNames() {
        return value -> value.equals("${mapping.table:jr_mapped_entry}") ? "stock_entry" : value;
    }

    @Produces
    Dialect dialect() {
        return new VertxPostgresDialect() {
            @Override
            public void paginate(PaginationContext ctx) {
                ctx.origin().space().sql("limit ").variable(ctx.getLimit()).sql(" offset ").variable(ctx.getOffset());
            }
        };
    }

    public static class ConfiguredDialect extends VertxPostgresDialect {
        @Override
        public void paginate(PaginationContext ctx) {
            ctx.origin().space().sql("offset ").variable(ctx.getOffset())
                    .sql(" rows fetch next ").variable(ctx.getLimit()).sql(" rows only");
        }
    }
}
