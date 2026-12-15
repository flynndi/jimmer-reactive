package io.github.flynndi.jimmer.reactive.vertx.mysql;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.MySqlTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class MySqlScalarSaveTest extends MySqlTestSupport {

    @Test
    void rejectsNullConflictTargetsBeforeMutation() throws Exception {
        var client = clientBuilder(NullableKeyItem.class).build();
        var input = NullableKeyItemDraft.$.produce(d -> d.setSku(null).setDescription("new"));
        var error = assertThrows(ExecutionException.class, () -> await(client.withConnection(db, bound -> bound.save(input))));
        assertInstanceOf(UnsupportedOperationException.class, error.getCause());
    }

    @Test
    void readsOnlyMissingColumnsOnTheWriteConnection() throws Exception {
        await(raw.query("create temporary table STORE(ID bigint unsigned auto_increment primary key, " +
                "NAME varchar(32), WEBSITE varchar(32) default 'homepage') auto_increment=41").execute());
        var client = clientBuilder(Store.class, StoreBook.class).build();
        var input = StoreDraft.$.produce(d -> d.setName("first"));
        var result = await(client.withConnection(db, bound -> bound.saveCommand(input)
                .setMode(INSERT_ONLY).execute(StoreFetcher.$.allTableFields())));
        assertEquals(41L, result.getModifiedEntity().id());
        assertEquals("homepage", result.getModifiedEntity().website());
        assertFalse(ImmutableObjects.isLoaded(input, StoreProps.ID));
        var assigned = StoreDraft.$.produce(d -> d.setId(91).setName("second"));
        var saved = await(client.withConnection(db, bound -> bound.saveCommand(assigned).setMode(INSERT_ONLY).execute()));
        assertEquals(1, saved.getTotalAffectedRowCount());
        assertEquals(91L, saved.getModifiedEntity().id());
        var unchanged = await(client.withConnection(db, bound -> bound.saveCommand(assigned).setMode(UPDATE_ONLY).execute()));
        assertTrue(unchanged.isAccepted());
        var missing = StoreDraft.$.produce(d -> d.setId(99).setName("missing"));
        assertFalse(await(client.withConnection(db, bound -> bound.saveCommand(missing).setMode(UPDATE_ONLY).execute()))
                .isAccepted());
    }

    @Test
    void checksVersionAndPreservesUnloadedColumns() throws Exception {
        await(raw.query("create temporary table VERSIONED_ITEM(ID bigint auto_increment primary key, " +
                "SKU varchar(32) unique, DESCRIPTION varchar(32), VERSION int)").execute());
        var client = clientBuilder(VersionedItem.class).build();
        var input = VersionedItemDraft.$.produce(d -> d.setSku("sku").setDescription("before"));
        var saved = await(client.withConnection(db, bound -> bound.saveCommand(input).setMode(INSERT_ONLY).execute()))
                .getModifiedEntity();
        assertEquals(0, saved.version());
        var edit = VersionedItemDraft.$.produce(d -> d.setId(saved.id()).setDescription("after").setVersion(0));
        var updated = await(client.withConnection(db, bound -> bound.saveCommand(edit).setMode(UPDATE_ONLY)
                .execute(VersionedItemFetcher.$.allTableFields()))).getModifiedEntity();
        assertEquals(1, updated.version());
        assertEquals("sku", updated.sku());
        assertEquals("after", updated.description());
        var error = assertThrows(ExecutionException.class, () -> await(client.withConnection(db,
                bound -> bound.saveCommand(edit).setMode(UPDATE_ONLY).execute())));
        assertInstanceOf(SaveException.OptimisticLockError.class, error.getCause());
        var tx = await(raw.begin());
        try {
            var stale = VersionedItemDraft.$.produce(edit, d -> d.setDescription("stale"));
            var conflict = assertThrows(ExecutionException.class, () -> await(client.withConnection(db,
                    bound -> bound.save(stale))));
            assertInstanceOf(SaveException.OptimisticLockError.class, conflict.getCause());
            assertEquals(updated, await(client.withConnection(db, bound -> bound.findById(VersionedItem.class, saved.id()))));
        } finally {
            await(tx.rollback());
        }
    }

    @Test
    void assignsTheUserIdOnceAndNeverOverwritesAnExistingKey() throws Exception {
        await(raw.query("create temporary table GENERATED_NODE(ID bigint primary key, NAME varchar(32) unique, " +
                "LABEL varchar(32), PARENT_ID bigint)").execute());
        var client = clientBuilder(GeneratedNode.class)
                .setIdGenerator(GeneratedNode.class, new GeneratedNode.NodeIds(100)).build();
        var input = GeneratedNodeDraft.$.produce(d -> d.setName("first").setLabel("old"));
        var created = await(client.withConnection(db, bound -> bound.saveCommand(input).setMode(INSERT_ONLY).execute()));
        assertEquals(100L, created.getModifiedEntity().id());
        var patch = GeneratedNodeDraft.$.produce(d -> d.setName("first").setLabel("new"));
        // The generated PK and natural key are independent conflict targets on MySQL.
        var noTx = assertThrows(ExecutionException.class, () -> await(client.withConnection(db, bound -> bound.save(patch))));
        assertInstanceOf(IllegalStateException.class, noTx.getCause());
        var tx = await(raw.begin());
        try {
            var ignored = await(client.withConnection(db, bound -> bound.saveCommand(patch)
                    .setMode(INSERT_IF_ABSENT).execute()));
            assertFalse(ignored.isAccepted());
            assertEquals(0, ignored.getTotalAffectedRowCount());
            assertEquals("old", await(raw.query("select LABEL from GENERATED_NODE").execute()).iterator().next().getString(0));
            assertEquals(100L, await(client.withConnection(db, bound -> bound.save(patch))).getModifiedEntity().id());
            var next = GeneratedNodeDraft.$.produce(d -> d.setName("next"));
            assertEquals(101L, await(client.withConnection(db, bound -> bound.save(next))).getModifiedEntity().id());
        } finally {
            await(tx.rollback());
        }
    }
}
