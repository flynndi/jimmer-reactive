package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionException;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.event.EntityListener;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.sqlclient.Tuple;

class PostgresSaveTest extends PostgresSaveSupport {

    @Test
    void listenersRequireTransactionsOnlyForTypesTheSaveCanWrite() throws Exception {
        var client = client(false);
        Store store = StoreDraft.$.produce(d -> d.setName("listened"));
        EntityListener<Store> storeListener = event -> fail("Unexpected save event");
        client.getTriggers().addEntityListener(Store.class, storeListener);
        var single = client.saveCommand(store).setMode(INSERT_ONLY);
        var batch = client.saveEntitiesCommand(List.of(store)).setMode(INSERT_ONLY);
        var newParent = client.saveCommand(book("child")).setMode(INSERT_ONLY).setAssociatedModeAll(APPEND);
        for (var command : List.of(single.execute(), batch.execute(), newParent.execute())) {
            var failure = assertThrows(CompletionException.class, () -> command.toCompletableFuture().join());
            assertInstanceOf(IllegalStateException.class, failure.getCause());
        }
        client.getTriggers().removeEntityListener(Store.class, storeListener);
        client.getTriggers().addEntityListener(StoreBook.class, event -> fail("Unexpected child event"));
        Store withChild = StoreDraft.$.produce(d -> d.setName("with child").addIntoBooks(b -> b.setName("new")));
        var failure = assertThrows(CompletionException.class,
                () -> client.save(withChild, INSERT_ONLY, APPEND).toCompletableFuture().join());
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(statements.isEmpty());

        Store emptyChildren = StoreDraft.$.produce(store, d -> d.setBooks(List.of()));
        var result = await(client.withConnection(new VertxReactiveConnection(observer), bound -> {
            assertSame(client.getTriggers(), bound.getTriggers());
            return bound.save(emptyChildren, INSERT_ONLY, APPEND);
        }));
        assertEquals(1, result.getTotalAffectedRowCount());
        assertEquals(1, statements.size());
    }

    @Test
    void insertsOneStoreWithoutRereadingUnloadedColumns() throws Exception {
        Store original = StoreDraft.$.produce(d -> d.setName("first"));
        var result = await(client(false).save(original, INSERT_ONLY, APPEND));

        assertSame(original, result.getOriginalEntity());
        assertFalse(ImmutableObjects.isLoaded(original, StoreProps.ID));
        Store saved = result.getModifiedEntity();
        assertEquals(101L, saved.id());
        assertEquals("first", saved.name());
        assertFalse(ImmutableObjects.isLoaded(saved, StoreProps.WEBSITE));
        assertFalse(ImmutableObjects.isLoaded(saved, StoreProps.BOOKS));
        assertEquals(1, result.getAffectedRowCount(Store.class));
        assertEquals(1, result.getTotalAffectedRowCount());
        assertEquals(1, statements.size());
        var rows = await(observer.query("select website from store where id = 101").execute());
        assertEquals("omitted", rows.iterator().next().getString(0));
    }

    @Test
    void explicitNullAndEmptyStringOverrideTheDatabaseDefault() throws Exception {
        Store original = StoreDraft.$.produce(d -> d.setName("second").setWebsite(null));
        var saved = await(client(false).save(original, INSERT_ONLY, APPEND)).getModifiedEntity();
        assertTrue(ImmutableObjects.isLoaded(saved, StoreProps.WEBSITE));
        assertNull(saved.website());
        var rows = await(observer.query("select website from store where id = 101").execute());
        assertNull(rows.iterator().next().getString(0));

        var empty = StoreDraft.$.produce(d -> d.setName("third").setWebsite(""));
        var emptyId = await(client(false).save(empty, INSERT_ONLY, APPEND)).getModifiedEntity().id();
        var stored = await(observer.preparedQuery("select website from store where id = $1")
                .execute(Tuple.of(emptyId)));
        assertEquals("", stored.iterator().next().getString(0));
    }

    @Test
    void cascadesBothGeneratedIdsWithoutAnExtraSelect() throws Exception {
        var original = book("new book");
        var result = await(client(false).save(original, INSERT_ONLY, APPEND));

        assertSame(original, result.getOriginalEntity());
        assertFalse(ImmutableObjects.isLoaded(original, StoreBookProps.ID));
        assertFalse(ImmutableObjects.isLoaded(original.store(), StoreProps.ID));
        var saved = result.getModifiedEntity();
        assertEquals(101L, saved.store().id());
        assertEquals("new store", saved.store().name());
        assertEquals(501L, saved.id());
        assertEquals(1, result.getAffectedRowCount(Store.class));
        assertEquals(1, result.getAffectedRowCount(StoreBook.class));
        assertEquals(2, result.getTotalAffectedRowCount());
        assertEquals(2, statements.size());
        var rows = await(observer.query("select id, store_id from store_book where name = 'new book'").execute());
        assertEquals(1, rows.size());
        var row = rows.iterator().next();
        assertEquals(saved.id(), row.getLong(0));
        assertEquals(saved.store().id(), row.getLong(1));
    }
}
