package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.core.Future;

class PostgresScalarSaveTest extends PostgresTestSupport {

    private final List<String> sql = new ArrayList<>();
    private final List<List<Object>> bindings = new ArrayList<>();
    private final List<ReactiveConnection> connections = new ArrayList<>();
    private ReactiveJSqlClient client;

    @BeforeEach
    void prepareTables() throws Exception {
        await(pool.query("""
                create temporary table stock_item (
                    id bigint generated always as identity primary key, sku text not null unique, description text
                )
                """).execute());
        await(pool.query("""
                create temporary table versioned_item (
                    id bigint generated always as identity primary key, sku text not null,
                    description text, version int not null
                )
                """).execute());
        client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(StockItem.class, VersionedItem.class, SysUser.class))
                .setDialect(new VertxPostgresDialect()).setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor(new ReactiveExecutor() {
                    public CompletionStage<ReactiveResultSet> select(ReactiveConnection con, String statement,
                            List<Object> args) {
                        record(con, statement, args);
                        return ReactiveExecutor.DEFAULT.select(con, statement, args);
                    }

                    public CompletionStage<Integer> update(ReactiveConnection con, String statement, List<Object> args) {
                        record(con, statement, args);
                        return ReactiveExecutor.DEFAULT.update(con, statement, args);
                    }
                }).build();
    }

    private void record(ReactiveConnection connection, String statement, List<Object> args) {
        connections.add(connection);
        sql.add(statement);
        bindings.add(args);
    }

    @Test
    void nullableBusinessKeyUsesTheDeclaredNullsNotDistinctConstraint() throws Exception {
        await(pool.query("create temporary table nullable_key_item(id bigint generated always as identity primary key, " +
                "sku text unique nulls not distinct, description text)").execute());
        var client = ReactiveJSqlClient.newBuilder().setDialect(new VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setEntityManager(new EntityManager(NullableKeyItem.class)).build();
        var first = NullableKeyItemDraft.$.produce(d -> d.setSku(null).setDescription("first"));
        var next = NullableKeyItemDraft.$.produce(first, d -> d.setDescription("next"));
        var id = await(client.save(first)).getModifiedEntity().id();
        assertEquals(id, await(client.save(next)).getModifiedEntity().id());
        var rows = await(pool.query("select description from nullable_key_item").execute());
        assertEquals(1, rows.size());
        assertEquals("next", rows.iterator().next().getString(0));
    }

    @Test
    void insertReturnsGeneratedIdentityAndCanBeReadBack() throws Exception {
        await(pool.query("""
                create temporary table sys_user(
                    id bigint generated always as identity (start with 41) primary key,
                    description text
                )
                """).execute());
        var user = SysUserDraft.$.produce(draft -> draft.setDescription("saved"));
        var result = await(client.saveCommand(user).setMode(INSERT_ONLY).execute());
        assertEquals(1, result.getAffectedRowCount(SysUser.class));
        assertEquals(41L, result.getModifiedEntity().id());

        var saved = await(client.findById(SysUserFetcher.$.description(), result.getModifiedEntity().id()));
        assertEquals(41L, saved.id());
        assertEquals("saved", saved.description());
        assertEquals(List.of(
                "insert into SYS_USER(DESCRIPTION) values($1) returning ID",
                "select tb_1_.ID, tb_1_.DESCRIPTION from SYS_USER tb_1_ where tb_1_.ID = $1"), sql);
        assertEquals(List.of(List.of("saved"), List.of(41L)), bindings);
    }

    @Test
    void aNativeUpsertReturnsTheSameIdentityAndUpdatesOnlyLoadedColumns() throws Exception {
        var first = StockItemDraft.$.produce(d -> d.setSku("adapter").setDescription("first"));
        var second = StockItemDraft.$.produce(d -> d.setSku("adapter").setDescription("second"));
        var pair = await(pool.withTransaction(raw -> Future.fromCompletionStage(
                client.withConnection(new VertxReactiveConnection(raw), bound -> bound.save(first, UPSERT, REPLACE).thenCompose(
                        inserted -> bound.save(second, UPSERT, REPLACE).thenApply(updated -> List.of(inserted, updated)))))));
        var inserted = pair.get(0);
        var updated = pair.get(1);
        assertSame(connections.get(0), connections.get(1));
        assertEquals(inserted.getModifiedEntity().id(), updated.getModifiedEntity().id());
        assertEquals(1, inserted.getAffectedRowCount(StockItem.class));
        assertEquals(1, updated.getAffectedRowCount(StockItem.class));
        assertEquals(List.of("adapter", "second"), bindings.getLast());
        assertEquals(2, sql.size());
        assertEquals("insert into STOCK_ITEM as tb_1_(SKU, DESCRIPTION) values($1, $2) on conflict(SKU) " +
                "do update set DESCRIPTION = excluded.DESCRIPTION returning ID", sql.getLast());
        var only = await(pool.query("select description from stock_item").execute());
        assertEquals(1, only.size());
        assertEquals("second", only.iterator().next().getString(0));
        var keyOnly = StockItemDraft.$.produce(d -> d.setSku("adapter"));
        assertEquals(inserted.getModifiedEntity().id(), await(client.save(keyOnly, UPSERT, REPLACE)).getModifiedEntity().id());
    }

    @Test
    void updateByIdDistinguishesMissingRowsAndNullFromOmission() throws Exception {
        await(pool.query("insert into stock_item(sku,description) values ('adapter','old')").execute());
        var patch = StockItemDraft.$.produce(d -> d.setId(1L).setDescription(null));
        var updated = await(client.save(patch, UPDATE_ONLY, REPLACE));
        assertEquals(1, updated.getTotalAffectedRowCount());
        assertTrue(updated.isAccepted());
        assertEquals(List.of("select tb_1_.ID from STOCK_ITEM tb_1_ where tb_1_.ID = $1",
                "update STOCK_ITEM set DESCRIPTION = $1 where ID = $2"), sql);
        assertSame(connections.getFirst(), connections.getLast());
        var row = await(pool.query("select sku,description from stock_item").execute()).iterator().next();
        assertEquals("adapter", row.getString(0));
        assertNull(row.getString(1));
        var missing = StockItemDraft.$.produce(patch, d -> d.setId(2L));
        var skipped = await(client.save(missing, UPDATE_ONLY, REPLACE));
        assertFalse(skipped.isAccepted());
        assertEquals(0, skipped.getTotalAffectedRowCount());
        assertSame(missing, skipped.getModifiedEntity());
        assertEquals(3, sql.size());
    }

    @Test
    void versionedUpsertLooksUpByKeyAndDoesNotOverwriteAStaleVersion() throws Exception {
        var first = VersionedItemDraft.$.produce(d -> d.setSku("adapter").setDescription("first"));
        var created = await(client.save(first, UPSERT, REPLACE)).getModifiedEntity();
        assertEquals(0, created.version());
        assertEquals("select tb_1_.ID from VERSIONED_ITEM tb_1_ where tb_1_.SKU = $1", sql.getFirst());
        assertFalse(sql.get(1).contains("on conflict"), sql.toString());
        assertSame(connections.get(0), connections.get(1));
        var patch = VersionedItemDraft.$.produce(first, d -> d.setVersion(0).setDescription("updated"));
        var saved = await(client.save(patch, UPSERT, REPLACE));
        assertEquals(created.id(), saved.getModifiedEntity().id());
        assertEquals(1, saved.getModifiedEntity().version());
        assertEquals(1, saved.getTotalAffectedRowCount());
        assertEquals("update VERSIONED_ITEM set DESCRIPTION = $1, VERSION = VERSION + 1 " +
                "where ID = $2 and SKU = $3 and VERSION = $4", sql.getLast());
        assertSame(connections.get(2), connections.get(3));
        var failure = assertThrows(ExecutionException.class, () -> await(client.save(patch, UPDATE_ONLY, REPLACE)));
        assertInstanceOf(SaveException.OptimisticLockError.class, failure.getCause());
        assertEquals(0, patch.version());
        var db = await(pool.query("select description,version from versioned_item").execute());
        assertEquals(1, db.size());
        assertEquals("updated", db.iterator().next().getString(0));
        assertEquals(1, db.iterator().next().getInteger(1));
        assertFalse(ImmutableObjects.isLoaded(patch, VersionedItemProps.ID));
    }

    @Test
    void anAssignedIdentityAndAnInsertIfAbsentConflictHaveDistinctOutcomes() throws Exception {
        var item = StockItemDraft.$.produce(d -> d.setId(100L).setSku("adapter"));
        var created = await(client.save(item, UPSERT, REPLACE));
        assertEquals(100L, created.getModifiedEntity().id());
        assertTrue(sql.getFirst().contains("overriding system value"), sql.toString());
        var rejected = await(client.save(StockItemDraft.$.produce(d -> d.setSku("adapter")), INSERT_IF_ABSENT, REPLACE));
        assertFalse(rejected.isAccepted());
        assertEquals(0, rejected.getTotalAffectedRowCount());
        assertFalse(ImmutableObjects.isLoaded(rejected.getModifiedEntity(), StockItemProps.ID));
    }
}
