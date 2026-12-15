package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import static io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Set;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.MappedEntryTable;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(MetadataProfile.class)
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
}
