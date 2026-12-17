package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.StreamSupport;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.TxEntryDraft;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;

abstract class TransactionRowsTestSupport {

    public static class Strict implements QuarkusTestProfile {
        private static final String SCHEMA = "jr_tx_" + UUID.randomUUID().toString().replace("-", "");

        @Override
        public Set<Class<?>> getEnabledAlternatives() {
            return Set.of(NestedTransactionTest.OuterWriter.class, NestedTransactionTest.InnerWriter.class,
                    TransactionRollbackRulesTest.Rules.class);
        }

        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.jimmer-reactive.<default>.mutation-transaction-required", "true",
                    "quarkus.jimmer-reactive.<default>.default-schema", SCHEMA,
                    "quarkus.datasource.<default>.reactive.max-size", "2");
        }
    }

    @Inject
    Vertx vertx;
    @Inject
    Pool pool;
    @ConfigProperty(name = "quarkus.jimmer-reactive.<default>.default-schema")
    @Inject
    String schema;

    SqlConnection observer;
    private boolean schemaCreated;

    Pool observerPool() {
        return pool;
    }

    @BeforeEach
    void createSharedTable() throws Exception {
        // Keep an independent session for observing committed rows and acquiring conflicting locks.
        observer = await(observerPool().getConnection().toCompletionStage());
        await(observer.query("create schema " + schema).execute().toCompletionStage());
        schemaCreated = true;
        await(observer.query("create table " + schema + ".jr_tx_entry(id bigint primary key)")
                .execute().toCompletionStage());
    }

    @AfterEach
    void dropSharedTable() throws Exception {
        if (observer != null) {
            try {
                if (schemaCreated) {
                    await(observer.query("drop schema " + schema + " cascade").execute().toCompletionStage());
                }
            } finally {
                await(observer.close().toCompletionStage());
            }
        }
    }

    List<Long> ids() throws Exception {
        var rows = await(observer.query("select id from " + schema + ".jr_tx_entry order by id")
                .execute().toCompletionStage());
        return StreamSupport.stream(rows.spliterator(), false).map(row -> row.getLong(0)).toList();
    }

    static Uni<Void> insert(MutinyJSqlClient sql, long id) {
        var entry = TxEntryDraft.$.produce(draft -> draft.setId(id));
        return sql.saveCommand(entry).setMode(SaveMode.INSERT_ONLY).execute().replaceWithVoid();
    }
}
