package io.github.flynndi.jimmer.reactive.quarkus.it.postgresmysql;

import static io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.AuditedEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.AuditedEntryDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.AuditedEntryProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.AuditedEntryTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.TestCache;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextPool;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Tuple;

@QuarkusTest
@TestProfile(MySqlDataSourceTest.Sources.class)
class MySqlDataSourceTest {
    public static class Sources implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.reactive.url", NativeDatabases.POSTGRES,
                    "quarkus.datasource.\"warehouse\".db-kind", "mysql",
                    "quarkus.datasource.\"warehouse\".reactive.url", NativeDatabases.MYSQL,
                    "quarkus.datasource.\"warehouse\".reactive.max-size", "1",
                    "quarkus.jimmer-reactive.default-schema", "pg_temp",
                    "quarkus.jimmer-reactive.transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.transaction-cache.flush-interval", "1h",
                    "quarkus.jimmer-reactive.\"warehouse\".transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.\"warehouse\".transaction-cache.flush-interval", "1h",
                    "quarkus.jimmer-reactive.\"warehouse\".mutation-transaction-required", "true");
        }

        @Produces
        ReactiveCacheFactory caches() {
            return TestCache.entries();
        }

        @Produces
        @ReactiveDataSource("warehouse")
        Filter<AuditedEntryProps> warehouseFilter() {
            return new Filter<>() {
                @Override
                public void filter(FilterArgs<AuditedEntryProps> args) {
                    args.where(args.getTable().code().ne("hidden"));
                }
            };
        }
    }

    @Inject
    Vertx vertx;
    @Inject
    Boundary boundary;
    @Inject
    Pool pg;
    @Inject
    MutinyJSqlClient catalog;
    @Inject
    @ReactiveDataSource("warehouse")
    Pool mysql;
    @Inject
    @ReactiveDataSource("warehouse")
    MutinyJSqlClient warehouse;
    @Inject
    @ReactiveDataSource("warehouse")
    ReactiveCacheFlusher warehouseLog;

    @BeforeEach
    void prepare() throws Exception {
        createRows(pg, "pg");
        createRows(mysql, "mysql");
    }

    @AfterEach
    void cleanUp() throws Exception {
        await(pg.query("drop table if exists pg_temp.jr_audited_entry").execute().toCompletionStage());
        await(mysql.query("drop temporary table if exists jr_audited_entry").execute().toCompletionStage());
        await(catalog.getCaches().invalidateAll());
        await(warehouse.getCaches().invalidateAll());
    }

    @Test
    void isolatesParametersFiltersAndCacheOnTheSameKeys() throws Exception {
        var table = AuditedEntryTable.$;
        var cache = assertInstanceOf(TestCache.class, catalog.getCaches().getObjectCache(AuditedEntry.class));
        var mysqlCache = assertInstanceOf(TestCache.class, warehouse.getCaches().getObjectCache(AuditedEntry.class));
        assertNotSame(cache, mysqlCache);
        // The warehouse filter does not implement CacheableFilter, so reads bypass this region.
        assertEquals("pg", await(catalog.findById(AuditedEntry.class, 1L).subscribeAsCompletionStage()).audit());
        assertEquals("mysql", await(warehouse.findById(AuditedEntry.class, 1L).subscribeAsCompletionStage()).audit());
        assertEquals(1, cache.reads);
        assertEquals(1, cache.writes);
        assertEquals(0, mysqlCache.reads);
        assertEquals(0, mysqlCache.writes);
        assertEquals(List.of(2L), await(catalog.createQuery(table).where(table.id().gt(1L))
                .select(table.id()).execute().subscribeAsCompletionStage()));
        assertTrue(await(warehouse.createQuery(table).where(table.id().gt(1L))
                .select(table.id()).execute().subscribeAsCompletionStage()).isEmpty());
    }

    @Test
    void rollsBackEachPoolAndRejectsSwitchingMidTransaction() throws Exception {
        var context = safeContext(vertx);
        for (var client : List.of(warehouse, catalog)) {
            var rollback = new IllegalStateException("rollback");
            var entry = AuditedEntryTable.$;
            var result = onContext(context, () -> boundary.run(() -> client.createUpdate(entry)
                    .set(entry.audit(), "pending").where(entry.id().eq(1L)).execute()
                    .invoke(count -> assertEquals(1, count))
                    .chain(count -> client.findById(AuditedEntry.class, 1L))
                    .invoke(row -> {
                        assertEquals("pending", row.audit());
                        throw rollback;
                    })));
            assertSame(rollback, assertThrows(ExecutionException.class, () -> await(result)).getCause());
        }
        var crossed = onContext(context, () -> boundary.run(() -> catalog.findById(AuditedEntry.class, 1L)
                .chain(row -> warehouse.findById(AuditedEntry.class, 1L))));
        var cause = assertThrows(ExecutionException.class, () -> await(crossed)).getCause();
        assertTrue(cause.getMessage().contains("Cannot use Jimmer data source 'warehouse'"), cause::toString);
        assertEquals("pg", audit(pg));
        assertEquals("mysql", audit(mysql));
    }

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() throws Exception {
        var context = safeContext(vertx);
        var entry = AuditedEntryDraft.$.produce(d -> d.setId(3L).setCode("new").setAudit("jimmer"));
        var table = AuditedEntryTable.$;
        var read = warehouse.findById(AuditedEntry.class, entry.id());
        var write = warehouse.saveCommand(entry).setMode(SaveMode.INSERT_ONLY).execute()
                .chain(() -> warehouse.createQuery(table).where(table.id().eq(entry.id()))
                        .select(Expression.numeric().sql(Long.class, "connection_id()")).fetchOne())
                .chain(id -> updateViaFrameworkConnection(entry.id(), id))
                .chain(() -> read)
                .invoke(row -> assertEquals("framework", row.audit()));

        var outside = onContext(context, () -> write);
        var cause = assertThrows(ExecutionException.class, () -> await(outside)).getCause();
        assertInstanceOf(IllegalStateException.class, cause);
        assertTrue(cause.getMessage().contains("requires an active transaction"), cause::getMessage);
        assertNull(await(read.subscribeAsCompletionStage()));

        var rollback = new IllegalStateException("rollback both writes");
        var failed = onContext(context, () -> boundary.run(() -> write.invoke(row -> {
            throw rollback;
        })));
        assertSame(rollback, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
        assertNull(await(read.subscribeAsCompletionStage()));

        assertPending(mysql, warehouseLog, 0);
        assertEquals(0, await(warehouseLog.flush().subscribeAsCompletionStage()));
        await(onContext(context, () -> boundary.run(() -> write)));
        assertEquals("framework", await(read.subscribeAsCompletionStage()).audit());
        assertFlushedOnce(mysql, warehouseLog, warehouse);
    }

    private Uni<Void> updateViaFrameworkConnection(long entryId, long connectionId) {
        // Direct pool queries bypass Quarkus transaction enlistment. Use the connection Jimmer enlisted.
        var framework = new TransactionalContextPool(mysql);
        return Uni.createFrom().completionStage(() -> framework.withConnection(connection -> connection.preparedQuery(
                "update jr_audited_entry set audit = 'framework' where id = ? and audit = 'jimmer' and connection_id() = ?")
                .execute(Tuple.of(entryId, connectionId))).toCompletionStage())
                .invoke(rows -> assertEquals(1, rows.rowCount()))
                .replaceWithVoid();
    }

    private static void createRows(Pool pool, String value) throws Exception {
        await(pool.query("create temporary table jr_audited_entry(id bigint primary key, code varchar(32), " +
                "audit varchar(32))").execute().toCompletionStage());
        await(pool.query("insert into jr_audited_entry values (1, 'visible', '" + value +
                "'), (2, 'hidden', 'hidden')").execute().toCompletionStage());
    }

    private static String audit(Pool pool) throws Exception {
        return await(pool.query("select audit from jr_audited_entry where id = 1").execute()
                .toCompletionStage()).iterator().next().getString(0);
    }
}
