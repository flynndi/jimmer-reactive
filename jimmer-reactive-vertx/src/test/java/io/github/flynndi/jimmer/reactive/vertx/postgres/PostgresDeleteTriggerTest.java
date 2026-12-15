package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.event.EntityListener;
import org.babyfish.jimmer.sql.model.ld.BoolKeyFile;
import org.babyfish.jimmer.sql.model.ld.BoolKeyFileTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class PostgresDeleteTriggerTest extends PostgresSaveSupport {

    @Test
    void physicalDeletesPublishOnlyMatchedRowsAndStopBeforeTheParentOnFailure() throws Exception {
        await(observer.query("""
                insert into store(name) values ('parent');
                insert into store_book(name, store_id) values ('child',101)
                """).execute());
        var client = client(false);
        var delivered = new ArrayList<Object>();
        client.getTriggers().addEntityListener(event -> {
            assertEquals(EntityEvent.Type.DELETE, event.getType());
            assertNull(event.getNewEntity());
            delivered.add(event.getOldEntity());
        });
        var failure = new IllegalArgumentException("child rejected");
        EntityListener<StoreBook> stop = event -> {
            throw failure;
        };
        client.getTriggers().addEntityListener(StoreBook.class, stop);
        var error = assertThrows(ExecutionException.class,
                () -> transaction(client, sql -> sql.getEntities().deleteCommand(Store.class, 101L)
                        .setDissociateAction(StoreBookProps.STORE, DissociateAction.DELETE).execute()));
        assertSame(failure, error.getCause());
        assertEquals(1, delivered.size());
        assertEquals(1, await(observer.query("select * from store_book").execute()).size());
        client.getTriggers().removeEntityListener(StoreBook.class, stop);
        delivered.clear();
        transaction(client, sql -> sql.getEntities().deleteCommand(Store.class, 101L)
                .setDissociateAction(StoreBookProps.STORE, DissociateAction.DELETE).execute());
        transaction(client, sql -> sql.deleteById(Store.class, 101L));
        assertEquals(2, delivered.size());
        assertEquals("child", ((StoreBook) delivered.getFirst()).name());
        assertEquals("parent", ((Store) delivered.getLast()).name());
    }

    @Test
    void conditionalLogicalDeleteUsesJimmersEventTypeAndHidesTheDeletedSnapshot() throws Exception {
        await(observer.query("""
                create table bool_key_file(id bigint primary key, path text, name text, deleted boolean);
                insert into bool_key_file values (1,'/one','active',false), (2,'/two','past',true)
                """).execute());
        var client = clientBuilder(false, BoolKeyFile.class).build();
        var events = new ArrayList<EntityEvent<BoolKeyFile>>();
        client.getTriggers().addEntityListener(BoolKeyFile.class, events::add);
        var file = BoolKeyFileTable.$;
        transaction(client, sql -> sql.createDelete(file).where(file.id().le(2L)).execute());
        transaction(client, sql -> sql.deleteByIds(BoolKeyFile.class, List.of(1L, 2L, 3L)));
        assertEquals(1, events.size());
        var event = events.getFirst();
        assertEquals(EntityEvent.Type.LOGICAL_DELETED, event.getType());
        assertEquals("active", event.getOldEntity().name());
        assertNull(event.getNewEntity());
        assertTrue(await(observer.query("select deleted from bool_key_file where id = 1").execute())
                .iterator().next().getBoolean(0));
    }

    @Test
    void settingTheForeignKeyToNullIsAnUpdateBeforeTheParentDelete() throws Exception {
        await(observer.query("""
                create table folder(id bigint primary key, name text, parent_id bigint references folder);
                insert into folder values (1,'parent',null),(2,'child',1)
                """).execute());
        var client = clientBuilder(false, Folder.class).build();
        var events = new ArrayList<EntityEvent<Folder>>();
        client.getTriggers().addEntityListener(Folder.class, events::add);
        transaction(client, sql -> sql.deleteById(Folder.class, 1L));
        assertEquals(2, events.size());
        assertEquals(EntityEvent.Type.UPDATE, events.getFirst().getType());
        assertEquals(1L, events.getFirst().getOldEntity().parent().id());
        assertNull(events.getFirst().getNewEntity().parent());
        assertEquals(EntityEvent.Type.DELETE, events.getLast().getType());
        assertEquals(1L, events.getLast().getId());
    }
}
