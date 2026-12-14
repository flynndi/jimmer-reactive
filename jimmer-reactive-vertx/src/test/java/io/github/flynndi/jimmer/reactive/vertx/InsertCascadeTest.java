package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PostgresSaveSupport.book;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class InsertCascadeTest {

    private final PendingInsertConnection connection = new PendingInsertConnection();

    @Test
    void waitsForTheParentAndBindsItsIdOnTheSameLease() {
        var result = connection.client().save(book("child"), INSERT_ONLY, APPEND).toCompletableFuture();
        assertEquals(List.of(List.of("new store")), connection.bindings);
        assertFalse(result.isDone());

        connection.reply(91L);
        assertEquals(List.of(List.of("new store"), List.of("child", 91L)), connection.bindings);
        assertFalse(result.isDone());
        assertEquals(0, connection.released);
        connection.reply(23L);
        var saved = result.resultNow().getModifiedEntity();
        assertEquals(91L, saved.store().id());
        assertEquals(23L, saved.id());
        assertEquals(1, connection.acquired);
        assertEquals(1, connection.released);
    }

    @Test
    void idOnlyTargetDoesNotScheduleAnInsert() {
        var store = StoreDraft.$.produce(d -> d.setId(77L));
        var book = StoreBookDraft.$.produce(d -> d.setName("existing").setStore(store));
        var result = connection.client().saveCommand(book).setMode(INSERT_ONLY).execute().toCompletableFuture();
        assertEquals(List.of(List.of("existing", 77L)), connection.bindings);
        connection.reply(12L);
        assertEquals(0, result.resultNow().getAffectedRowCount(Store.class));
        assertEquals(77L, result.resultNow().getModifiedEntity().store().id());
    }

    @Test
    void missingParentIdStopsTheCascade() {
        var result = connection.client().save(book("child"), INSERT_ONLY, APPEND).toCompletableFuture();
        connection.reply();
        assertInstanceOf(ExecutionException.class, result.exceptionNow());
        assertEquals(1, connection.bindings.size());
        assertEquals(1, connection.released);
    }

    @Test
    void checksEveryGraphForGeneratedKeysBeforeWritingAnExplicitId() {
        var client = connection.client(new MySqlDialect());
        var first = StoreDraft.$.produce(d -> d.setId(1L).setName("first"));
        var parent = StoreDraft.$.produce(d -> d.setId(2L).setName("parent").addIntoBooks(b -> b.setName("book")));
        var result = client.saveEntities(List.of(first, parent), INSERT_ONLY, APPEND).toCompletableFuture();
        var error = assertInstanceOf(UnsupportedOperationException.class, result.exceptionNow());
        assertTrue(error.getMessage().contains("generated IDs"), error::getMessage);
        assertTrue(connection.bindings.isEmpty());
        assertEquals(1, connection.released);
    }

    @Test
    void cancellationDrainsTheFirstChildAndSkipsRemainingSiblings() {
        var parent = StoreDraft.$.produce(d -> d.setName("parent")
                .addIntoBooks(b -> b.setName("first")).addIntoBooks(b -> b.setName("later")));
        var result = connection.client().save(parent, INSERT_ONLY, APPEND).toCompletableFuture();
        connection.reply(91L);
        assertEquals(List.of(List.of("parent"), List.of("first", 91L)), connection.bindings);
        assertTrue(result.cancel(false));
        assertEquals(0, connection.released);
        connection.reply(501L);
        assertEquals(2, connection.bindings.size());
        assertEquals(1, connection.released);
    }

    @Test
    void cancellationDrainsTheParentAndSkipsTheChild() {
        var result = connection.client().save(book("child"), INSERT_ONLY, APPEND).toCompletableFuture();
        assertTrue(result.cancel(false));
        assertEquals(0, connection.released);
        connection.reply(91L);
        assertEquals(1, connection.bindings.size());
        assertEquals(1, connection.released);
    }
}
