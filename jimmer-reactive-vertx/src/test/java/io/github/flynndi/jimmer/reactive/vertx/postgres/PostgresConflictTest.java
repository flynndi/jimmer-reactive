package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItem;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemProps;
import io.vertx.pgclient.PgException;

class PostgresConflictTest extends PostgresTestSupport {
    private final AtomicInteger investigations = new AtomicInteger();
    private boolean failInvestigation;
    private ReactiveJSqlClient client;

    @BeforeEach
    void createTable() throws Exception {
        await(pool.query("""
                create temporary table stock_item(
                    id bigint generated always as identity primary key,
                    sku text constraint inventory_code_unique unique,
                    description text constraint inventory_description_unique unique)
                """).execute());
        await(pool.query("insert into stock_item(sku, description) values ('existing', 'used')").execute());
        client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(StockItem.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((connection, sql, args) -> {
                    if (sql.toLowerCase(java.util.Locale.ROOT).contains("select ")) {
                        investigations.incrementAndGet();
                        if (failInvestigation) {
                            return connection.select("select missing_column from stock_item", List.of());
                        }
                    }
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                })
                .build();
    }

    private Throwable conflict(ReactiveJSqlClient sql, String sku, String description) {
        var entity = StockItemDraft.$.produce(draft -> draft.setSku(sku).setDescription(description));
        return assertThrows(ExecutionException.class, () -> await(sql.saveCommand(entity)
                .setMode(SaveMode.INSERT_ONLY).setConstraintViolationTranslatable(true).execute())).getCause();
    }

    @Test
    void returnsDriverDiagnosticsWithoutAnExternalTransaction() {
        var error = assertInstanceOf(UniqueConstraintViolation.class, conflict(client, "existing", "new"));
        assertEquals("23505", error.getSqlState());
        assertEquals("inventory_code_unique", error.getConstraint());
        assertEquals("stock_item", error.getTable());
        assertInstanceOf(PgException.class, error.getCause());
        assertEquals(0, investigations.get());
    }

    @Test
    void checkAndForeignKeyViolationsKeepTheirDriverErrorAndLeaveTheTransactionUsable() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var tx = await(raw.begin());
            await(raw.query("create temporary table allowed_description (name text primary key)").execute());
            await(raw.query("insert into allowed_description values ('used')").execute());
            await(raw.query("""
                    alter table stock_item
                        add constraint description_not_empty check (description <> ''),
                        add constraint description_fk foreign key (description) references allowed_description(name)
                    """).execute());
            var conn = new VertxReactiveConnection(raw);
            var invalid = StockItemDraft.$.produce(d -> d.setSku("existing").setDescription(""));
            var check = assertThrows(ExecutionException.class, () -> await(client.withConnection(conn,
                    bound -> bound.saveCommand(invalid).setMode(SaveMode.INSERT_ONLY).execute())));
            var checkError = assertInstanceOf(PgException.class, check.getCause());
            assertEquals("23514", checkError.getSqlState());
            assertEquals("description_not_empty", checkError.getConstraint());

            var missingTarget = StockItemDraft.$.produce(d -> d.setSku("available").setDescription("missing"));
            var foreignKey = assertThrows(ExecutionException.class, () -> await(client.withConnection(conn,
                    bound -> bound.saveCommand(missingTarget).setMode(SaveMode.INSERT_ONLY).execute())));
            var fkError = assertInstanceOf(PgException.class, foreignKey.getCause());
            assertEquals("23503", fkError.getSqlState());
            assertEquals("description_fk", fkError.getConstraint());
            assertEquals(0, investigations.get());
            assertEquals(1, await(raw.query("select count(*)::int from stock_item").execute()).iterator().next().getInteger(0));
            await(tx.rollback());
        } finally {
            await(raw.close());
        }
    }

    @Test
    void diagnosesModelKeyConflictsAndLeavesOuterWritesToTheOwner() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var tx = await(raw.begin());
            await(raw.query("insert into stock_item(sku) values ('other-work')").execute());
            var conn = new VertxReactiveConnection(raw);
            var duplicate = StockItemDraft.$.produce(d -> d.setSku("existing"));
            var conflict = assertThrows(ExecutionException.class, () -> await(
                    client.withConnection(conn, bound -> bound.saveCommand(duplicate).setMode(SaveMode.INSERT_ONLY).execute())))
                    .getCause();
            var unique = assertInstanceOf(SaveException.NotUnique.class, conflict);
            assertTrue(unique.isMatched(StockItemProps.SKU));
            assertEquals("existing", unique.getValue(StockItemProps.SKU));
            var diagnostic = assertInstanceOf(UniqueConstraintViolation.class, unique.getCause());
            assertEquals("inventory_code_unique", diagnostic.getConstraint());
            assertInstanceOf(PgException.class, diagnostic.getCause());
            assertEquals(1, investigations.get());
            // Description also has a unique constraint, but it is not the mapped natural key.
            var other = StockItemDraft.$.produce(d -> d.setSku("available").setDescription("used"));
            var unrelated = assertThrows(ExecutionException.class,
                    () -> await(client.withConnection(conn, bound -> bound.saveCommand(other).setMode(SaveMode.INSERT_ONLY)
                            .setConstraintViolationTranslatable(true).execute())))
                    .getCause();
            assertEquals("inventory_description_unique",
                    assertInstanceOf(UniqueConstraintViolation.class, unrelated).getConstraint());
            assertEquals(2, investigations.get());
            assertEquals(2, await(raw.query("select count(*)::int from stock_item").execute()).iterator().next().getInteger(0));
            await(tx.rollback());
            assertEquals(1, await(raw.query("select count(*)::int from stock_item").execute()).iterator().next().getInteger(0));
        } finally {
            await(raw.close());
        }
    }

    @Test
    void distinguishesOtherRowsFromTheUpdateTargetAndRetainsAmbiguousErrors() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var tx = await(raw.begin());
            var conn = new VertxReactiveConnection(raw);
            await(raw.query("insert into stock_item(sku, description) values ('second', 'busy')").execute());
            var ownKey = StockItemDraft.$.produce(d -> d.setId(1L).setSku("existing").setDescription("busy"));
            for (var mode : List.of(SaveMode.UPDATE_ONLY, SaveMode.UPSERT)) {
                var error = assertThrows(ExecutionException.class, () -> await(client.withConnection(conn,
                        bound -> bound.saveCommand(ownKey).setMode(mode).execute()))).getCause();
                assertEquals("inventory_description_unique",
                        assertInstanceOf(UniqueConstraintViolation.class, error).getConstraint());
            }
            var upsertByKey = StockItemDraft.$.produce(d -> d.setSku("existing").setDescription("busy"));
            var byKey = assertThrows(ExecutionException.class, () -> await(client.withConnection(conn,
                    bound -> bound.save(upsertByKey)))).getCause();
            assertEquals("inventory_description_unique",
                    assertInstanceOf(UniqueConstraintViolation.class, byKey).getConstraint());

            var otherKey = StockItemDraft.$.produce(d -> d.setId(1L).setSku("second"));
            var other = assertThrows(ExecutionException.class, () -> await(client.withConnection(conn,
                    bound -> bound.saveCommand(otherKey).setMode(SaveMode.UPDATE_ONLY).execute()))).getCause();
            assertTrue(assertInstanceOf(SaveException.NotUnique.class, other).isMatched(StockItemProps.SKU));

            // Both the supplied ID and the natural key already exist. The model alone cannot select one.
            var ambiguous = assertThrows(ExecutionException.class, () -> await(client.withConnection(conn,
                    bound -> bound.saveCommand(otherKey).setMode(SaveMode.INSERT_ONLY).execute()))).getCause();
            assertInstanceOf(UniqueConstraintViolation.class, ambiguous);
            assertEquals(1, await(raw.query("select 1").execute()).iterator().next().getInteger(0));
            await(tx.rollback());
        } finally {
            await(raw.close());
        }
    }

    @Test
    void unsupportedSavepointsDoNotTriggerAnInvestigationInTheFailedTransaction() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var tx = await(raw.begin());
            var driver = new VertxReactiveConnection(raw);
            var connection = new ReactiveConnection() {
                public boolean isTransactionActive() {
                    return driver.isTransactionActive();
                }

                public UniqueConstraintViolation uniqueConstraintViolation(Throwable error) {
                    return driver.uniqueConstraintViolation(error);
                }

                public String renderSql(String sql, List<Integer> positions, int count) {
                    return driver.renderSql(sql, positions, count);
                }

                public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
                    return driver.select(sql, args);
                }
            };
            var item = StockItemDraft.$.produce(d -> d.setSku("existing"));
            var failure = assertThrows(ExecutionException.class, () -> await(client.withConnection(connection,
                    bound -> bound.saveCommand(item).setMode(SaveMode.INSERT_ONLY)
                            .setConstraintViolationTranslatable(true).execute())))
                    .getCause();
            assertEquals("23505", assertInstanceOf(UniqueConstraintViolation.class, failure).getSqlState());
            assertEquals(0, investigations.get());
            var probe = assertThrows(ExecutionException.class, () -> await(raw.query("select 1").execute()));
            assertEquals("25P02", assertInstanceOf(PgException.class, probe.getCause()).getSqlState());
            await(tx.rollback());
        } finally {
            await(raw.close());
        }
    }

    @Test
    void failedDiagnosticQueryPreservesFirstErrorAndRollsBackTheDiagnostic() throws Exception {
        failInvestigation = true;
        var raw = await(pool.getConnection());
        try {
            var tx = await(raw.begin());
            var item = StockItemDraft.$.produce(d -> d.setSku("existing"));
            var failure = assertThrows(ExecutionException.class,
                    () -> await(client.withConnection(new VertxReactiveConnection(raw),
                            bound -> bound.saveCommand(item).setMode(SaveMode.INSERT_ONLY)
                                    .setConstraintViolationTranslatable(true).execute())))
                    .getCause();
            var unique = assertInstanceOf(UniqueConstraintViolation.class, failure);
            assertEquals("23505", assertInstanceOf(PgException.class, unique.getCause()).getSqlState());
            assertEquals("42703", assertInstanceOf(PgException.class, unique.getSuppressed()[0]).getSqlState());
            assertEquals(1, investigations.get());
            assertEquals(1, await(raw.query("select 1").execute()).iterator().next().getInteger(0));
            await(tx.rollback());
        } finally {
            await(raw.close());
        }
    }
}
