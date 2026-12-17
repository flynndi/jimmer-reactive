package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.config;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.Set;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PaginationContext;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.MappedEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.MappedEntryTable;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(MetadataStrategyTest.Profile.class)
class MetadataStrategyTest {
    @Inject
    EntityManager entities;
    @Inject
    ReactiveJSqlClient defaults;
    @Inject
    Pool pool;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventoryPool;

    @Test
    void mapsTheSameEntityAndPaginatesUsingEachDataSourcesStrategies() throws Exception {
        verify(defaults, pool, "jr_catalog", "catalog_entry", "ID", "offset $2 rows fetch next $3 rows only");
        verify(inventory, inventoryPool, "jr_inventory", "stock_entry", "stock_id", "limit $2 offset $3");
    }

    private void verify(ReactiveJSqlClient client, Pool source, String schema, String name, String id, String page)
            throws Exception {
        assertSame(entities, ((ReactiveJSqlClientImplementor) client).getEntityManager());
        String table = schema + "." + name;
        var raw = await(source.getConnection().toCompletionStage());
        try {
            var tx = await(raw.begin().toCompletionStage());
            try {
                await(raw.query("create schema " + schema).execute().toCompletionStage());
                await(raw.query("create table " + table + " as select 7::bigint as " + id).execute().toCompletionStage());
                var entry = MappedEntryTable.$;
                var rows = await(client.withConnection(new VertxReactiveConnection(raw),
                        bound -> bound.createQuery(entry).where(entry.id().eq(7L))
                                .select(Expression.string().sql("current_query()")).limit(1).execute()));
                String sql = rows.getFirst();
                assertTrue(sql.contains("from " + table + " "), sql);
                assertTrue(sql.contains("." + id + " = $1"), sql);
                assertTrue(sql.endsWith(page), sql);
            } finally {
                await(tx.rollback().toCompletionStage());
            }
        } finally {
            await(raw.close().toCompletionStage());
        }
    }

    @Test
    void resolvesLegacyNamesAndFallbacksAndReportsMissingKeys() {
        var resolver = ((ReactiveJSqlClientImplementor) defaults).getMetadataStrategy().getMetaStringResolver();
        assertEquals("catalog_entry", resolver.resolve("{mapping.table}"));
        assertEquals("jr_catalog_entry", resolver.resolve("jr_${mapping.other:${mapping.table}}"));
        var failure = assertThrows(ConfigurationException.class, () -> resolver.resolve("jr_${mapping.missing}"));
        assertEquals(Set.of("mapping.missing"), failure.getConfigKeys());
        assertTrue(failure.getMessage().contains("jr_${mapping.missing}"));
    }

    public static class Profile implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                    "quarkus.jimmer-reactive.<default>.default-schema", "jr_catalog",
                    "quarkus.jimmer-reactive.\"inventory\".default-schema", "unused",
                    "quarkus.jimmer-reactive.<default>.dialect", ConfiguredDialect.class.getName(),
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
}
