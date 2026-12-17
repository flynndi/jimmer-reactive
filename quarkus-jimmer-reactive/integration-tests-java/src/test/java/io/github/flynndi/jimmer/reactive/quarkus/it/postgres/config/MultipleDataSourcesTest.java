package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.config;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.MultipleDataSourcesProfile;
import io.quarkus.arc.InactiveBeanException;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(MultipleDataSourcesProfile.class)
class MultipleDataSourcesTest extends BookTestSupport {

    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventoryPool;
    @Inject
    @ReactiveDataSource("paused")
    InjectableInstance<ReactiveJSqlClient> paused;
    @Inject
    @ReactiveDataSource("paused")
    InjectableInstance<Pool> pausedPool;
    @Inject
    @ReactiveDataSource("offline")
    InjectableInstance<ReactiveJSqlClient> offline;
    @Inject
    MutinyJSqlClient mutiny;
    @Inject
    @ReactiveDataSource("inventory")
    MutinyJSqlClient inventoryMutiny;
    @Inject
    @ReactiveDataSource("custom")
    MutinyJSqlClient customMutiny;
    @Inject
    @ReactiveDataSource("paused")
    InjectableInstance<MutinyJSqlClient> pausedMutiny;
    @Inject
    @ReactiveDataSource("offline")
    InjectableInstance<MutinyJSqlClient> offlineMutiny;

    @Test
    void eachClientUsesItsOwnDatabaseAndConfiguration() throws Exception {
        assertNotEquals(databaseName(pool), databaseName(inventoryPool));
        await(inventoryPool.query("create temporary table jimmer_book as " +
                "select 1::bigint as id, 'in stock'::text as name").execute().toCompletionStage());
        try {
            assertEquals("original", await(client.findById(TempBook.class, 1L)).name());
            assertEquals("in stock", await(inventory.findById(TempBook.class, 1L)).name());
            assertEquals("original", await(mutiny.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());
            assertEquals("in stock", await(inventoryMutiny.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());
            assertEquals("in stock", await(customMutiny.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());
            assertEquals(7, ((ReactiveJSqlClientImplementor) client).getDefaultBatchSize());
            assertEquals(13, ((ReactiveJSqlClientImplementor) inventory).getDefaultBatchSize());
            assertEquals(9, ((ReactiveJSqlClientImplementor) inventory).getDefaultListBatchSize());
        } finally {
            await(inventoryPool.query("drop table pg_temp.jimmer_book").execute().toCompletionStage());
        }
    }

    @Test
    void clientActivationFollowsItsOwnFlagAndPool() {
        assertTrue(pausedPool.getHandle().getBean().isActive());
        var pausedResult = paused.getHandle().getBean().checkActive();
        assertFalse(pausedResult.value());
        assertTrue(pausedResult.inactiveReason().contains("quarkus.jimmer-reactive.\"paused\".active"));
        assertThrows(InactiveBeanException.class, paused::get);
        assertThrows(InactiveBeanException.class, pausedMutiny::get);
        var offlineResult = offline.getHandle().getBean().checkActive();
        assertFalse(offlineResult.value());
        assertTrue(offlineResult.inactiveReason().contains("offline"));
        assertThrows(InactiveBeanException.class, offlineMutiny::get);
    }

    private static String databaseName(Pool source) throws Exception {
        return await(source.query("select current_database()").execute().toCompletionStage())
                .iterator().next().getString(0);
    }
}
