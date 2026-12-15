package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItem;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemProps;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemTable;
import io.vertx.pgclient.PgException;

class PostgresExceptionTranslatorTest extends PostgresTestSupport {

    private ReactiveJSqlClient.Builder builder;
    private final StockItem item = StockItemDraft.$.produce(d -> d.setSku("existing"));

    @BeforeEach
    void createTable() throws Exception {
        await(pool.query("""
                create temporary table stock_item(id bigint generated always as identity primary key, sku text unique);
                insert into stock_item(sku) values ('existing')
                """).execute());
        builder = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(StockItem.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool));
    }

    @Test
    void translatesQueryFailuresAndDiagnosedWritesWithTheirOriginalSql() throws Exception {
        var client = builder.addExceptionTranslator(new ReactiveExceptionTranslator<PgException>() {
            public Exception translate(PgException e, Args args) {
                assertEquals("42703", e.getSqlState());
                assertTrue(args.sql().toLowerCase(Locale.ROOT).contains("description"));
                return new IllegalArgumentException(args.purpose().toString(), e);
            }
        }).addExceptionTranslator(new ReactiveExceptionTranslator<SaveException.NotUnique>() {
            public Exception translate(SaveException.NotUnique e, Args args) {
                assertTrue(e.isMatched(StockItemProps.SKU));
                assertEquals(ExecutionPurpose.MUTATE, args.purpose());
                assertTrue(args.sql().toLowerCase(Locale.ROOT).startsWith("insert"), args.sql());
                return new IllegalStateException("save", e);
            }
        }).build();
        var table = StockItemTable.$;
        var query = failure(client.createQuery(table).select(table.description()).execute());
        assertEquals("QUERY", assertInstanceOf(IllegalArgumentException.class, query).getMessage());
        assertInstanceOf(PgException.class, query.getCause());
        assertEquals("UPDATE", failure(client.createUpdate(table).set(table.description(), "x").execute()).getMessage());
        assertEquals("DELETE", failure(client.createDelete(table).where(table.description().eq("x")).execute()).getMessage());
        var raw = await(pool.getConnection());
        try {
            var tx = await(raw.begin());
            var write = failure(client.withConnection(new VertxReactiveConnection(raw),
                    c -> c.saveCommand(item).setMode(INSERT_ONLY).execute()));
            assertEquals("save", assertInstanceOf(IllegalStateException.class, write).getMessage());
            var diagnosis = assertInstanceOf(SaveException.NotUnique.class, write.getCause());
            assertInstanceOf(PgException.class, diagnosis.getCause().getCause());
            assertEquals(1, await(raw.query("select 1").execute()).size());
            await(tx.rollback());
        } finally {
            await(raw.close());
        }
    }

    @Test
    void derivedSingleAndBatchCommandsOverrideOnlyTheirOwnType() {
        var client = builder.addExceptionTranslator(new Conflict("global")).build();
        var single = client.saveCommand(item).setMode(INSERT_ONLY);
        var batch = client.saveEntitiesCommand(List.of(item)).setMode(INSERT_ONLY);
        assertSame(single, single.addExceptionTranslator(null));
        assertSame(batch, batch.addExceptionTranslator(null));
        var one = new Conflict("one");
        var two = new Conflict("two");
        assertEquals("one", failure(single.addExceptionTranslator(one).setTransactionRequired(false).execute()).getMessage());
        assertEquals("two", failure(single.addExceptionTranslator(two).execute()).getMessage());
        assertEquals("two", failure(batch.addExceptionTranslator(two).setMode(INSERT_ONLY).execute()).getMessage());
        assertEquals("one", failure(batch.addExceptionTranslator(one).execute()).getMessage());
        assertEquals("global", failure(single.execute()).getMessage());
        assertEquals("global", failure(batch.execute()).getMessage());
    }

    private record Conflict(String message) implements ReactiveExceptionTranslator<UniqueConstraintViolation> {
        @Override
        public Exception translate(UniqueConstraintViolation e, Args args) {
            return new IllegalArgumentException(message, e);
        }
    }

    private Throwable failure(CompletionStage<?> result) {
        return assertThrows(ExecutionException.class, () -> await(result)).getCause();
    }
}
