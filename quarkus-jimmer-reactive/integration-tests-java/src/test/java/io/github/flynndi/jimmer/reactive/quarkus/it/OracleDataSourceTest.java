package io.github.flynndi.jimmer.reactive.quarkus.it;

import static io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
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
            return Map.of("quarkus.datasource.reactive", "false",
                    "quarkus.datasource.devservices.enabled", "false",
                    "quarkus.datasource.\"ledger\".db-kind", "oracle",
                    "quarkus.datasource.\"ledger\".reactive.url", NativeDatabases.ORACLE,
                    "quarkus.datasource.\"ledger\".username", NativeDatabases.ORACLE_USER,
                    "quarkus.datasource.\"ledger\".password", NativeDatabases.ORACLE_PASSWORD,
                    "quarkus.datasource.\"ledger\".reactive.max-size", "1",
                    "quarkus.jimmer-reactive.\"ledger\".mutation-transaction-required", "true");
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

    @Test
    void frameworkReadsGeneratedIdBeforeRollback() throws Exception {
        // Oracle DDL commits implicitly, so keep it outside the business transaction.
        await(pool.query("create table " + TABLE + " (ID number(19) generated always as identity " +
                "(start with 41) primary key, CODE varchar2(32))").execute().toCompletionStage());
        try {
            var entry = AuditedEntryDraft.$.produce(d -> d.setCode("pending"));
            var framework = new TransactionalContextPool(pool);
            var rollback = new IllegalStateException("roll back Oracle insert");
            var write = client.saveCommand(entry).setMode(SaveMode.INSERT_ONLY).execute()
                    .call(saved -> assertStoredCode(client, saved.getModifiedEntity().id(), entry.code()))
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
            assertEquals(0, await(pool.query("select ID from " + TABLE).execute().toCompletionStage()).size());
        } finally {
            await(pool.query("drop table " + TABLE + " purge").execute().toCompletionStage());
        }
    }
}
