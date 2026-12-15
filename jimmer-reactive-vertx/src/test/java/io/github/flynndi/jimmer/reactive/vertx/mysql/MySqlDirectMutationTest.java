package io.github.flynndi.jimmer.reactive.vertx.mysql;

import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.model.ld.BoolKeyFile;
import org.babyfish.jimmer.sql.model.ld.BoolKeyFileTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.MySqlTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.model.save.VersionedItem;
import io.github.flynndi.jimmer.reactive.vertx.model.save.VersionedItemTable;

class MySqlDirectMutationTest extends MySqlTestSupport {

    @Test
    void countsOnlyRowsWithTheExpectedVersion() throws Exception {
        await(raw.query("create temporary table VERSIONED_ITEM(ID bigint primary key, VERSION int)").execute());
        await(raw.query("insert into VERSIONED_ITEM values (1, 2)").execute());
        var client = clientBuilder(VersionedItem.class).build();
        var item = VersionedItemTable.$;
        var count = await(client.withConnection(db, bound -> {
            var write = bound.createUpdate(item).set(item.version(), item.version().plus(1))
                    .where(item.id().eq(1L), item.version().eq(2));
            return write.execute().thenCompose(first -> {
                assertEquals(1, first);
                return write.execute();
            });
        }));
        assertEquals(0, count);
        assertEquals(3, await(raw.query("select VERSION from VERSIONED_ITEM").execute()).iterator().next().getInteger(0));
    }

    @Test
    void directLogicalDeleteAndPhysicalIdDeleteUseDifferentAliases() throws Exception {
        await(raw.query("create temporary table BOOL_KEY_FILE(ID bigint primary key, DELETED boolean)").execute());
        await(raw.query("insert into BOOL_KEY_FILE values (7, false)").execute());
        var client = clientBuilder(BoolKeyFile.class).build();
        var file = BoolKeyFileTable.$;
        int deleted = await(client.withConnection(db,
                bound -> bound.createDelete(file).where(file.id().eq(7L)).execute()));
        assertEquals(1, deleted);
        assertEquals(0, await(client.withConnection(db, bound -> bound.deleteById(BoolKeyFile.class, 7L)))
                .getTotalAffectedRowCount());
        assertEquals(1, await(client.withConnection(db,
                bound -> bound.deleteById(BoolKeyFile.class, 7L, DeleteMode.PHYSICAL))).getTotalAffectedRowCount());
        assertEquals(0, await(raw.query("select ID from BOOL_KEY_FILE").execute()).size());
    }
}
