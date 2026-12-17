package io.github.flynndi.jimmer.reactive.quarkus.it.sqlserver;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntryDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TestCache;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextPool;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Tuple;

@QuarkusTest
@TestProfile(SqlServerDataSourceTest.Source.class)
class SqlServerDataSourceTest {

    public static class Source implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.<default>.reactive", "false",
                    "quarkus.datasource.<default>.devservices.enabled", "false",
                    "quarkus.jimmer-reactive.\"ledger\".transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.\"ledger\".transaction-cache.flush-interval", "1h",
                    "quarkus.datasource.\"ledger\".db-kind", "mssql",
                    "quarkus.datasource.\"ledger\".reactive.url", NativeDatabases.SQL_SERVER,
                    "quarkus.datasource.\"ledger\".reactive.max-size", "1",
                    "quarkus.jimmer-reactive.\"ledger\".mutation-transaction-required", "true");
        }

        @Produces
        ReactiveCacheFactory caches() {
            return TestCache.entries();
        }

        @Produces
        @ReactiveDataSource("ledger")
        ReactiveCustomizer identity() {
            return builder -> builder.setIdGenerator(AuditedEntry.class, IdentityIdGenerator.INSTANCE)
                    .setMetaStringResolver(name -> name.equals("jr_audited_entry") ? "#jr_audited_entry" : name);
        }
    }

    @Inject
    Vertx vertx;
    @Inject
    Boundary boundary;
    @Inject
    @ReactiveDataSource("ledger")
    Pool pool;
    @Inject
    @ReactiveDataSource("ledger")
    MutinyJSqlClient client;
    @Inject
    @ReactiveDataSource("ledger")
    ReactiveCacheFlusher flusher;

    @AfterEach
    void dropTable() throws Exception {
        await(pool.query("drop table if exists #jr_audited_entry").execute().toCompletionStage());
    }

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() throws Exception {
        await(pool.query("create table #jr_audited_entry(ID bigint identity(41, 1) primary key, " +
                "CODE nvarchar(32) unique, AUDIT nvarchar(32))").execute().toCompletionStage());
        var entry = AuditedEntryDraft.$.produce(d -> d.setCode("new").setAudit("pending"));
        var framework = new TransactionalContextPool(pool);
        var insert = client.saveCommand(entry).setMode(SaveMode.INSERT_ONLY).execute();
        var write = insert.call(saved -> assertStoredCode(client, saved.getModifiedEntity().id(), entry.code()))
                .chain(saved -> {
                    long id = saved.getModifiedEntity().id();
                    assertEquals(41L, id);
                    assertEquals(1, saved.getAffectedRowCount(AuditedEntry.class));
                    // Only a connection that sees the uncommitted row can violate the unique constraint.
                    return Uni.createFrom()
                            .completionStage(() -> framework.withConnection(connection -> connection.preparedQuery(
                                    "insert into #jr_audited_entry(CODE, AUDIT) select CODE, AUDIT from #jr_audited_entry where ID = @P1")
                                    .execute(Tuple.of(id))).toCompletionStage());
                });
        var failed = onContext(safeContext(vertx), () -> boundary.run(() -> write));
        var cause = assertThrows(ExecutionException.class, () -> await(failed)).getCause();
        assertEquals(2627, assertInstanceOf(DatabaseException.class, cause).getErrorCode());
        var rows = pool.query("select ID from #jr_audited_entry");
        assertEquals(0, await(rows.execute().toCompletionStage()).size());
        assertPending(pool, flusher, 0);
        await(onContext(safeContext(vertx), () -> boundary.run(() -> insert)));
        assertEquals(1, await(rows.execute().toCompletionStage()).size());
        assertFlushedOnce(pool, flusher, client);
    }
}
