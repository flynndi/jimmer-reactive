package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PostgresSaveSupport.book;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class InsertGuardTest {

    private final PendingInsertConnection connection = new PendingInsertConnection();

    @Test
    void rejectsUnsupportedModesAndBothInvalidShapesBeforeBorrowing() {
        var client = connection.client();
        var command = client.saveCommand(book("child"));
        reject(command);
        reject(command.setMode(UPDATE_ONLY));
        reject(command.setMode(INSERT_ONLY));

        var books = StoreDraft.$.produce(d -> d.setName("new").setBooks(List.of()));
        var nested = StoreBookDraft.$.produce(d -> d.setName("child").setStore(books));
        reject(client.saveCommand(nested).setMode(INSERT_ONLY).setAssociatedModeAll(APPEND));
        var withId = StoreBookDraft.$.produce(book("child"), d -> d.setId(19L));
        reject(client.saveCommand(withId).setMode(INSERT_ONLY).setAssociatedModeAll(APPEND));
        assertEquals(0, connection.acquired);
        assertTrue(connection.bindings.isEmpty());
    }

    @Test
    void transactionOverrideLeavesTheOriginalCommandUnchanged() {
        var store = StoreDraft.$.produce(d -> d.setName("store"));
        var command = connection.client().saveCommand(store).setMode(INSERT_ONLY);
        var strict = command.setTransactionRequired(true).execute().toCompletableFuture();
        assertInstanceOf(IllegalStateException.class, strict.exceptionNow());
        assertTrue(connection.bindings.isEmpty());
        assertEquals(1, connection.released);
        var allowed = command.execute().toCompletableFuture();
        connection.reply(5L);
        assertEquals(5L, allowed.resultNow().getModifiedEntity().id());
        assertEquals(2, connection.released);
    }

    @Test
    void rejectsInvalidEntityAtCommandCreation() {
        var entities = connection.client().getEntities();
        assertThrows(IllegalArgumentException.class, () -> entities.saveCommand(null));
        assertThrows(IllegalArgumentException.class, () -> entities.saveCommand(List.of(book("child"))));
        StoreDraft.$.produce(draft -> assertThrows(IllegalArgumentException.class, () -> entities.saveCommand(draft)));
        assertEquals(0, connection.acquired);
    }

    @Test
    void commandCannotOutliveTheBoundConnection() {
        var leaked = new AtomicReference<ReactiveSimpleEntitySaveCommand<StoreBook>>();
        connection.client().withConnection(connection, bound -> {
            leaked.set(bound.getEntities().saveCommand(book("child")).setMode(INSERT_ONLY).setAssociatedModeAll(APPEND));
            return completedFuture(null);
        }).toCompletableFuture().resultNow();
        assertInstanceOf(IllegalStateException.class, leaked.get().execute().toCompletableFuture().exceptionNow());
        assertEquals(0, connection.acquired);
        assertTrue(connection.bindings.isEmpty());
    }

    private static void reject(ReactiveSimpleEntitySaveCommand<?> command) {
        assertInstanceOf(UnsupportedOperationException.class, command.execute().toCompletableFuture().exceptionNow());
    }
}
