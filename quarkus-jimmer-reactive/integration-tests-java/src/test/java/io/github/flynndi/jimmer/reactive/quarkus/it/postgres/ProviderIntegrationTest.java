package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import static io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport.await;
import static org.junit.jupiter.api.Assertions.*;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.ArchivedEntryTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.GeneratedEntryDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.GeneratedEntryFetcher;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(ProviderProfile.class)
class ProviderIntegrationTest {
    @Inject
    ReactiveJSqlClient defaults;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    Pool pool;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventoryPool;
    @Inject
    ReactiveCacheFlusher flusher;
    @Inject
    ProviderProfile.Evictions evictions;

    @Test
    void providersAndCommittedInvalidationsFollowTheirOwnDataSource() throws Exception {
        exercise(pool, defaults, 101, "entry", false);
        assertEquals(0, await(flusher.flush().subscribeAsCompletionStage()));
        assertEquals(0, evictions.defaults.get());

        exercise(pool, defaults, 101, "entry", true);
        assertTrue(await(flusher.flush().subscribeAsCompletionStage()) > 0);
        assertEquals(1, evictions.defaults.get());

        exercise(inventoryPool, inventory, 202, "I:entry", true);
        await(evictions.retried);
        assertEquals(2, evictions.inventory.get());
        assertEquals(1, evictions.defaults.get());
    }

    private static void exercise(Pool pool, ReactiveJSqlClient client, long id, String storedName, boolean commit)
            throws Exception {
        var raw = await(pool.getConnection().toCompletionStage());
        try {
            var tx = await(raw.begin().toCompletionStage());
            await(raw.query("create temporary table jr_generated_entry(id bigint primary key, name text not null)").execute()
                    .toCompletionStage());
            await(raw.query("create temporary table jr_archived_entry(id bigint primary key, deleted_millis bigint not null)")
                    .execute().toCompletionStage());
            await(raw.query("insert into pg_temp.jr_archived_entry values (1, 0)").execute().toCompletionStage());
            var model = GeneratedEntryDraft.$.produce(d -> d.setName("entry"));
            var row = await(client.withConnection(new VertxReactiveConnection(raw),
                    bound -> bound.saveCommand(model).setMode(SaveMode.INSERT_ONLY).execute().thenCompose(saved -> {
                        assertEquals(id, saved.getModifiedEntity().id());
                        var t = ArchivedEntryTable.$;
                        return bound.createDelete(t).where(t.id().eq(1L)).execute();
                    }).thenCompose(deleted -> {
                        assertEquals(1, deleted);
                        return bound.findById(GeneratedEntryFetcher.$.label(), id);
                    })));
            assertEquals("entry#" + id, row.label());
            var saved = await(raw.query("select name from pg_temp.jr_generated_entry").execute().toCompletionStage());
            assertEquals(storedName, saved.iterator().next().getString(0));
            var result = await(raw.query("select deleted_millis from pg_temp.jr_archived_entry").execute().toCompletionStage());
            assertEquals(73L, result.iterator().next().getLong(0));
            await((commit ? tx.commit() : tx.rollback()).toCompletionStage());
        } finally {
            await(raw.close().toCompletionStage());
        }
    }
}
