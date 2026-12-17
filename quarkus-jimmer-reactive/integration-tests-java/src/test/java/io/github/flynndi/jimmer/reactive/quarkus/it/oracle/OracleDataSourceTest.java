package io.github.flynndi.jimmer.reactive.quarkus.it.oracle;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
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
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Tuple;

@QuarkusTest
@TestProfile(OracleDataSourceTest.Source.class)
class OracleDataSourceTest {

    private static final String TABLE = "JR_TX_" + UUID.randomUUID().toString().substring(0, 8);

    public static class Source implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.<default>.reactive", "false",
                    "quarkus.datasource.<default>.devservices.enabled", "false",
                    "quarkus.jimmer-reactive.\"ledger\".transaction-cache.enabled", "true",
                    "quarkus.jimmer-reactive.\"ledger\".transaction-cache.flush-interval", "1h",
                    "quarkus.datasource.\"ledger\".db-kind", "oracle",
                    "quarkus.datasource.\"ledger\".reactive.url", NativeDatabases.ORACLE,
                    "quarkus.datasource.\"ledger\".username", NativeDatabases.ORACLE_USER,
                    "quarkus.datasource.\"ledger\".password", NativeDatabases.ORACLE_PASSWORD,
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
                    .setMetaStringResolver(name -> name.equals("jr_audited_entry") ? TABLE : name);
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

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() throws Exception {
        // Oracle DDL commits implicitly, so keep it outside the business transaction.
        await(pool.query("create table " + TABLE + " (ID number(19) generated always as identity " +
                "(start with 41) primary key, CODE varchar2(32))").execute().toCompletionStage());
        try {
            var entry = AuditedEntryDraft.$.produce(d -> d.setCode("pending"));
            var framework = new TransactionalContextPool(pool);
            var rollback = new IllegalStateException("roll back Oracle insert");
            var insert = client.saveCommand(entry).setMode(SaveMode.INSERT_ONLY).execute();
            var write = insert.call(saved -> assertStoredCode(client, saved.getModifiedEntity().id(), entry.code()))
                    .chain(saved -> {
                        long id = saved.getModifiedEntity().id();
                        assertEquals(41L, id);
                        return Uni.createFrom().completionStage(() -> framework.withConnection(connection -> connection
                                .preparedQuery("select CODE from " + TABLE + " where ID = ?")
                                .execute(Tuple.of(id))).toCompletionStage());
                    }).invoke(rows -> {
                        assertEquals(entry.code(), rows.iterator().next().getString(0));
                        throw rollback;
                    });
            var failed = onContext(safeContext(vertx), () -> boundary.run(() -> write));
            assertSame(rollback, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
            var rows = pool.query("select ID from " + TABLE);
            assertEquals(0, await(rows.execute().toCompletionStage()).size());
            assertPending(pool, flusher, 0);
            await(onContext(safeContext(vertx), () -> boundary.run(() -> insert)));
            assertEquals(1, await(rows.execute().toCompletionStage()).size());
            assertFlushedOnce(pool, flusher, client);
        } finally {
            await(pool.query("drop table " + TABLE + " purge").execute().toCompletionStage());
        }
    }
}
