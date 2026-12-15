package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class PostgresSaveTriggerTest extends PostgresSaveSupport {

    @Test
    void capturesAssignedIdsBeforeTheSaveProjectionAndNeverFiresOnReread() throws Exception {
        var client = client(false);
        var events = new ArrayList<EntityEvent<Store>>();
        client.getTriggers().addEntityListener(Store.class, events::add);
        var input = StoreDraft.$.produce(d -> d.setName("new"));
        var saved = transaction(client, sql -> sql.saveCommand(input).setMode(INSERT_ONLY)
                .setSaveReturningEnabled(false).execute(StoreFetcher.$.website())).getModifiedEntity();
        assertEquals("omitted", saved.website());
        assertFalse(ImmutableObjects.isLoaded(saved, StoreProps.NAME));
        assertEquals(2, statements.size(), statements::toString);
        assertEquals(1, events.size());
        var event = events.getFirst();
        assertEquals(EntityEvent.Type.INSERT, event.getType());
        assertEquals(saved.id(), event.getId());
        assertEquals("new", event.getNewEntity().name());
        assertNull(event.getOldEntity());
    }

    @Test
    void sharesOneLockedOriginalQueryWithTheInterceptorAndSkipsUnchangedAndMissingRows() throws Exception {
        await(observer.query("insert into store(name) values ('one'), ('two')").execute());
        var client = clientBuilder(false).addDraftInterceptor(new DraftInterceptor<Store, StoreDraft>() {
            @Override
            public void beforeSave(StoreDraft draft, Store original) {
                if (original.id() == 101L)
                    draft.setName(original.name() + "-updated");
            }
        }).build();
        var events = new ArrayList<EntityEvent<Store>>();
        client.getTriggers().addEntityListener(Store.class, events::add);
        var input = List.of(StoreDraft.$.produce(d -> d.setId(102).setName("two")),
                StoreDraft.$.produce(d -> d.setId(404).setName("absent")),
                StoreDraft.$.produce(d -> d.setId(101).setName("draft")));
        var saved = transaction(client, sql -> sql.saveEntities(input, UPDATE_ONLY, REPLACE));
        assertFalse(saved.getItems().get(1).isAccepted());
        assertEquals(1L, statements.stream().filter(s -> s.startsWith("select ")).count(), statements::toString);
        assertTrue(statements.getFirst().contains("for update"), statements::toString);
        assertEquals(1, events.size());
        assertEquals("one", events.getFirst().getOldEntity().name());
        assertEquals("one-updated", events.getFirst().getNewEntity().name());
    }

    @Test
    void repeatedBatchKeysSeeThePreviousWriteInsteadOfTheInitialSnapshot() throws Exception {
        await(observer.query("insert into store(name) values ('first')").execute());
        var client = client(false);
        var events = new ArrayList<EntityEvent<Store>>();
        client.getTriggers().addEntityListener(Store.class, events::add);
        var updates = List.of("second", "second", "first").stream()
                .map(name -> StoreDraft.$.produce(d -> d.setId(101L).setName(name))).toList();
        transaction(client, sql -> sql.saveEntities(updates, UPDATE_ONLY, REPLACE));
        assertEquals(List.of("first", "second"), events.stream().map(e -> e.getOldEntity().name()).toList());
        assertEquals(List.of("second", "first"), events.stream().map(e -> e.getNewEntity().name()).toList());
    }

    @Test
    void naturalKeyUpdateRetainsTheIncrementedVersionEvenWhenTheResultExcludesIt() throws Exception {
        await(observer.query("""
                create table versioned_item(id bigint primary key, sku text, description text, version int);
                insert into versioned_item values (1,'sku','old',3)
                """).execute());
        var client = clientBuilder(false, VersionedItem.class).build();
        var events = new ArrayList<EntityEvent<VersionedItem>>();
        client.getTriggers().addEntityListener(VersionedItem.class, events::add);
        var patch = VersionedItemDraft.$.produce(d -> d.setSku("sku").setVersion(3).setDescription("new"));
        var saved = transaction(client, sql -> sql.saveCommand(patch).setMode(UPDATE_ONLY)
                .setSaveResultReadsAllProperties(true).execute(VersionedItemFetcher.$.description()));
        assertFalse(ImmutableObjects.isLoaded(saved.getModifiedEntity(), VersionedItemProps.VERSION));
        assertEquals(1, events.size());
        assertEquals(3, events.getFirst().getOldEntity().version());
        assertEquals(4, events.getFirst().getNewEntity().version());
    }

    @Test
    void followsTheWriteOrderAcrossAParentAndItsChildrenAndKeepsOnlyForeignKeys() throws Exception {
        var client = client(false);
        var calls = new ArrayList<String>();
        client.getTriggers().addEntityListener(Store.class, e -> calls.add("store " + e.getId()));
        client.getTriggers().addEntityListener(StoreBook.class, e -> {
            var store = e.getNewEntity().store();
            assertTrue(ImmutableObjects.isIdOnly(store));
            calls.add("book " + e.getId() + " in " + store.id());
        });
        transaction(client, sql -> sql.save(book("new"), INSERT_ONLY, APPEND));
        var graph = StoreDraft.$.produce(d -> d.setName("other")
                .addIntoBooks(b -> b.setName("first")).addIntoBooks(b -> b.setName("last")));
        transaction(client, sql -> sql.save(graph, INSERT_ONLY, APPEND));
        assertEquals(List.of("store 101", "book 501 in 101", "store 102", "book 502 in 102", "book 503 in 102"), calls);
        assertEquals(5, statements.size(), statements::toString);
    }

    @Test
    void failureStopsTheRemainingSiblingsAndRollsBackTheParent() throws Exception {
        var client = client(false);
        var failure = new IllegalStateException("reject child");
        client.getTriggers().addEntityListener(StoreBook.class, event -> {
            throw failure;
        });
        var graph = StoreDraft.$.produce(d -> d.setName("new")
                .addIntoBooks(b -> b.setName("first")).addIntoBooks(b -> b.setName("last")));
        var error = assertThrows(ExecutionException.class,
                () -> transaction(client, sql -> sql.save(graph, INSERT_ONLY, APPEND)));
        assertSame(failure, error.getCause());
        assertEquals(2, statements.size(), statements::toString);
        assertEquals(0, await(observer.query("select id from store").execute()).size());
        assertEquals(0, await(observer.query("select id from store_book").execute()).size());
    }

    @Test
    void batchedInsertsNotifyInInputOrderAcrossShapesAndStopOnFailure() throws Exception {
        var client = client(false);
        var names = new ArrayList<String>();
        client.getTriggers().addEntityListener(Store.class, e -> {
            names.add(e.getNewEntity().name());
            if (names.size() == 2)
                throw new IllegalStateException("reject second");
        });
        var inputs = List.of(StoreDraft.$.produce(d -> d.setName("first")),
                StoreDraft.$.produce(d -> d.setName("second").setWebsite("site")),
                StoreDraft.$.produce(d -> d.setName("last")));
        var error = assertThrows(ExecutionException.class,
                () -> transaction(client, sql -> sql.saveEntities(inputs, INSERT_ONLY, REPLACE)));
        assertEquals("reject second", error.getCause().getMessage());
        assertEquals(List.of("first", "second"), names);
        // PostgreSQL sequence allocations survive a rollback, even for a failed batch.
        var sequence = await(observer.query("select last_value from store_id_seq").execute());
        assertEquals(102L, sequence.iterator().next().getLong(0));
        assertEquals(0, await(observer.query("select id from store").execute()).size());
    }

    @Test
    void associationOnlyListenersReceiveBothTransferAndDissociation() throws Exception {
        await(observer.query("""
                create table folder (id bigint primary key, name text, parent_id bigint references folder);
                insert into folder values (1,'first',null),(2,'other',null),(3,'moved',2),(4,'removed',1)
                """).execute());
        var client = clientBuilder(false, Folder.class).setTargetTransferable(true).build();
        var events = new ArrayList<AssociationEvent>();
        client.getTriggers().addAssociationListener(FolderProps.PARENT, events::add);
        var replacement = FolderDraft.$.produce(d -> d.setId(1).addIntoChildren(c -> c.setId(3)));
        transaction(client, sql -> sql.save(replacement, UPDATE_ONLY, REPLACE));
        assertEquals(2, events.size());
        assertEquals(3L, events.getFirst().getSourceId());
        assertEquals(2L, events.getFirst().getDetachedTargetId());
        assertEquals(1L, events.getFirst().getAttachedTargetId());
        assertEquals(4L, events.getLast().getSourceId());
        assertEquals(1L, events.getLast().getDetachedTargetId());
        assertNull(events.getLast().getAttachedTargetId());
    }
}
