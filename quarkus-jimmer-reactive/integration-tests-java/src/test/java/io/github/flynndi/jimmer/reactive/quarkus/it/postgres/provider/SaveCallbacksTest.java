package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.provider;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntry;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntryDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntryProps;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(SaveCallbacksTest.Callbacks.class)
class SaveCallbacksTest {

    public static class Callbacks implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.datasource.\"inventory\".db-kind", "postgresql",
                    "quarkus.datasource.\"inventory\".reactive.max-size", "1");
        }

        @Produces
        DraftPreProcessor<AuditedEntryDraft> audit() {
            return new DraftPreProcessor<>() {
                @Override
                public void beforeSave(AuditedEntryDraft draft) {
                    draft.setAudit("created");
                }
            };
        }

        @Produces
        @ReactiveDataSource("inventory")
        DraftInterceptor<AuditedEntry, AuditedEntryDraft> inventoryAudit() {
            return new DraftInterceptor<>() {
                @Override
                public void beforeSave(AuditedEntryDraft draft, AuditedEntry original) {
                    draft.setAudit(draft.audit() + "-inventory");
                }
            };
        }

        @Produces
        @ReactiveDataSource("inventory")
        ReactiveExceptionTranslator<SaveException.NotUnique> duplicateCode() {
            return new ReactiveExceptionTranslator<>() {
                @Override
                public Exception translate(SaveException.NotUnique ex, Args args) {
                    return new IllegalArgumentException("Duplicate inventory code", ex);
                }
            };
        }
    }

    @Inject
    ReactiveJSqlClient catalog;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    Pool pool;
    @Inject
    @ReactiveDataSource("inventory")
    Pool stock;

    @Test
    void appliesAuditAndTranslatesTheSameBusinessKeyOnlyOnInventory() throws Exception {
        var ordinary = assertInstanceOf(SaveException.NotUnique.class, saveTwice(catalog, pool, "created"));
        assertTrue(ordinary.isMatched(AuditedEntryProps.CODE));
        var translated = assertInstanceOf(IllegalArgumentException.class, saveTwice(inventory, stock, "created-inventory"));
        assertEquals("Duplicate inventory code", translated.getMessage());
        assertInstanceOf(SaveException.NotUnique.class, translated.getCause());
    }

    private Throwable saveTwice(ReactiveJSqlClient client, Pool source, String audit) throws Exception {
        var raw = await(source.getConnection().toCompletionStage());
        try {
            var tx = await(raw.begin().toCompletionStage());
            await(raw.query("create temporary table jr_audited_entry(id bigint primary key, code text unique, audit text)")
                    .execute().toCompletionStage());
            var connection = new VertxReactiveConnection(raw);
            var first = AuditedEntryDraft.$.produce(d -> d.setId(1L).setCode("A"));
            var second = AuditedEntryDraft.$.produce(d -> d.setId(2L).setCode("A"));
            await(client.withConnection(connection, bound -> bound.saveCommand(first).setMode(SaveMode.INSERT_ONLY).execute()));
            var failure = assertThrows(ExecutionException.class, () -> await(client.withConnection(connection,
                    bound -> bound.saveCommand(second).setMode(SaveMode.INSERT_ONLY).execute())));
            var rows = await(raw.query("select audit from pg_temp.jr_audited_entry").execute().toCompletionStage());
            assertEquals(1, rows.size());
            assertEquals(audit, rows.iterator().next().getString(0));
            await(tx.rollback().toCompletionStage());
            return failure.getCause();
        } finally {
            await(raw.close().toCompletionStage());
        }
    }
}
