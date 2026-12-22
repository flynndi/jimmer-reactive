package io.github.flynndi.jimmer.reactive.quarkus.it.mysqlmariadb;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.dialect.MariaDbDialect;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntryDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntryTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TestCache;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(MariaDbDataSourceTest.Sources.class)
class MariaDbDataSourceTest {

    public static class Sources implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.<default>.reactive", "false",
                    "quarkus.datasource.<default>.devservices.enabled", "false",
                    "quarkus.jimmer-reactive.\"catalog\".transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.\"catalog\".transaction-cache.flush-interval", "1h",
                    "quarkus.datasource.\"catalog\".db-kind", "mariadb",
                    "quarkus.datasource.\"catalog\".reactive.url", NativeDatabases.MARIADB,
                    "quarkus.datasource.\"catalog\".reactive.max-size", "1",
                    "quarkus.datasource.\"warehouse\".db-kind", "mysql",
                    "quarkus.datasource.\"warehouse\".reactive.url", NativeDatabases.MYSQL,
                    "quarkus.datasource.\"warehouse\".reactive.max-size", "1");
        }

        @Produces
        ReactiveCacheFactory caches() {
            return TestCache.entries();
        }

        @Produces
        @ReactiveDataSource("catalog")
        ReactiveCustomizer identity() {
            return builder -> builder.setIdGenerator(AuditedEntry.class, IdentityIdGenerator.INSTANCE);
        }

        @Produces
        @ReactiveDataSource("warehouse")
        ReactiveCustomizer assigned() {
            return builder -> builder.setIdGenerator(AuditedEntry.class, (UserIdGenerator<Long>) type -> 501L);
        }
    }

    @Inject
    Vertx vertx;
    @Inject
    Boundary boundary;
    @Inject
    @ReactiveDataSource("catalog")
    Pool maria;
    @Inject
    @ReactiveDataSource("catalog")
    MutinyJSqlClient catalog;
    @Inject
    @ReactiveDataSource("catalog")
    ReactiveCacheFlusher flusher;
    @Inject
    @ReactiveDataSource("warehouse")
    Pool mysql;
    @Inject
    @ReactiveDataSource("warehouse")
    MutinyJSqlClient warehouse;

    @AfterEach
    void dropTables() throws Exception {
        String drop = "drop temporary table if exists jr_audited_entry";
        await(maria.query(drop).execute().toCompletionStage());
        await(mysql.query(drop).execute().toCompletionStage());
    }

    @Test
    void eachTransactionClosesItsCursorBeforeReusingTheOnlyConnection() throws Exception {
        assertStreaming(maria, catalog, "maria");
        assertStreaming(mysql, warehouse, "mysql");
    }

    private void assertStreaming(Pool pool, MutinyJSqlClient sql, String prefix) throws Exception {
        await(pool.query("create temporary table jr_audited_entry(id bigint primary key, code varchar(32))")
                .execute().toCompletionStage());
        await(pool.query("insert into jr_audited_entry values (1,'a'),(2,'b'),(3,'c')").execute().toCompletionStage());
        var table = AuditedEntryTable.$;
        var rows = sql.createQuery(table).where(table.id().gt(0L)).orderBy(table.id()).select(table.code()).stream(1);
        var context = safeContext(vertx);
        var first = onContext(context, () -> boundary.run(() -> rows.select().first(2).collect().asList()));
        assertEquals(List.of("a", "b"), await(first), prefix);
        var all = onContext(context, () -> boundary.run(() -> rows.collect().asList()));
        assertEquals(List.of("a", "b", "c"), await(all), prefix);
    }

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() throws Exception {
        await(maria.query("create temporary table jr_audited_entry(id bigint auto_increment primary key, " +
                "code varchar(32), audit varchar(32)) engine=InnoDB").execute().toCompletionStage());
        var context = safeContext(vertx);
        var write = insert(catalog, MariaDbDialect.class);
        var rollback = new IllegalStateException("roll back MariaDB insert");
        var failed = onContext(context, () -> boundary.run(() -> write.invoke(id -> {
            throw rollback;
        })));
        assertSame(rollback, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
        assertEquals(0, await(maria.query("select id from jr_audited_entry").execute().toCompletionStage()).size());
        assertPending(maria, flusher, 0);
        assertEquals(await(onContext(context, () -> boundary.run(() -> write))), onlyId(maria));
        assertFlushedOnce(maria, flusher, catalog);
    }

    @Test
    void isolatesDialectsGeneratedIdsAndTransactionsOnTheSharedDriver() throws Exception {
        String columns = ", code varchar(32), audit varchar(32)) engine=InnoDB";
        String ddl = "create temporary table jr_audited_entry(id bigint ";
        await(maria.query(ddl + "auto_increment primary key" + columns + " auto_increment=41").execute().toCompletionStage());
        await(mysql.query(ddl + "primary key" + columns).execute().toCompletionStage());

        var context = safeContext(vertx);
        assertEquals(41L, await(onContext(context, () -> boundary.run(() -> insert(catalog, MariaDbDialect.class)))));
        assertEquals(501L, await(onContext(context, () -> boundary.run(() -> insert(warehouse, MySqlDialect.class)))));

        var crossed = onContext(context, () -> boundary.run(() -> insert(catalog, MariaDbDialect.class)
                .chain(id -> warehouse.findById(AuditedEntry.class, 501L))));
        var cause = assertThrows(ExecutionException.class, () -> await(crossed)).getCause();
        assertTrue(cause.getMessage().contains("Cannot use Jimmer data source 'warehouse'"), cause::toString);

        // Only the first transaction on each pool committed.
        assertEquals(41L, onlyId(maria));
        assertEquals(501L, onlyId(mysql));
        assertFlushedOnce(maria, flusher, catalog);
    }

    private static long onlyId(Pool pool) throws Exception {
        var rows = await(pool.query("select id from jr_audited_entry").execute().toCompletionStage());
        assertEquals(1, rows.size());
        return rows.iterator().next().getLong(0);
    }

    private static Uni<Long> insert(MutinyJSqlClient client, Class<?> dialect) {
        return client.execute(sql -> {
            var runtime = assertInstanceOf(ReactiveJSqlClientImplementor.class, sql);
            assertEquals(dialect, runtime.getDialect().getClass());
            var entry = AuditedEntryDraft.$.produce(d -> d.setCode("new").setAudit("insert"));
            return sql.saveCommand(entry).setMode(SaveMode.INSERT_ONLY).execute();
        }).map(result -> result.getModifiedEntity().id())
                .call(id -> assertStoredCode(client, id, "new"));
    }
}
