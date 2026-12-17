package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.client;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

import jakarta.inject.Inject;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.event.EntityListener;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.test.junit.QuarkusTest;
import io.vertx.core.Future;

@QuarkusTest
class MutinyMutationTest extends BookTestSupport {

    @Inject
    MutinyJSqlClient mutiny;

    @Test
    void optionsApplyOnlyToTheDerivedSaveCommandAndFetcherShapesTheResult() throws Exception {
        var book = TempBookDraft.$.produce(d -> d.setId(2L).setName("Java"));
        var command = mutiny.getEntities().saveCommand(book).setMode(INSERT_ONLY).setAssociatedModeAll(APPEND);
        var strict = command.setTransactionRequired(true).setConstraintViolationTranslatable(false);
        var failure = assertThrows(ExecutionException.class, () -> await(strict.execute().subscribeAsCompletionStage()));
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertNull(await(mutiny.findById(TempBook.class, 2L).subscribeAsCompletionStage()));

        var result = await(command.execute(TempBookFetcher.$).subscribeAsCompletionStage());
        assertSame(book, result.getOriginalEntity());
        assertEquals(2L, result.getModifiedEntity().id());
        assertFalse(ImmutableObjects.isLoaded(result.getModifiedEntity(), TempBookProps.NAME));
        assertEquals("Java", await(mutiny.findById(TempBookFetcher.$.name(), 2L).subscribeAsCompletionStage()).name());
    }

    @Test
    void batchResultsFollowInputOrderAndReflectTheInsertedRows() throws Exception {
        var books = List.of(TempBookDraft.$.produce(d -> d.setId(3L).setName("three")),
                TempBookDraft.$.produce(d -> d.setId(2L).setName("two")));
        var result = await(mutiny.saveEntities(books, INSERT_ONLY, APPEND).subscribeAsCompletionStage());
        assertEquals(2, result.getAffectedRowCount(TempBook.class));
        assertEquals(books.size(), result.getItems().size());
        for (int i = 0; i < books.size(); i++) {
            var item = result.getItems().get(i);
            assertTrue(item.isAccepted());
            assertSame(books.get(i), item.getOriginalEntity());
            assertEquals(books.get(i), item.getModifiedEntity());
            assertEquals(books.get(i), await(mutiny.getEntities().findById(TempBook.class, books.get(i).id())
                    .subscribeAsCompletionStage()));
        }
    }

    @Test
    void batchDeleteIsColdAndCommandOptionsDoNotLeak() throws Exception {
        var command = mutiny.getEntities().deleteAllCommand(TempBook.class, List.of(1L, 1L, 99L))
                .setMode(DeleteMode.PHYSICAL);
        var strict = command.setTransactionRequired(true).execute();
        var delete = command.execute();
        var failure = assertThrows(ExecutionException.class, () -> await(strict.subscribeAsCompletionStage()));
        var cause = assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(cause.getMessage().contains("requires an active transaction"), cause::getMessage);
        assertNotNull(await(client.findById(TempBook.class, 1L)));

        assertEquals(1, await(delete.subscribeAsCompletionStage()).getAffectedRowCount(TempBook.class));
        assertEquals(0, await(delete.subscribeAsCompletionStage()).getTotalAffectedRowCount());
    }

    @Test
    void updateFiresATransactionListenerAndDeleteReportsAffectedRowsOnEverySubscription() throws Exception {
        var book = TempBookTable.$;
        var events = new ArrayList<EntityEvent<TempBook>>();
        EntityListener<TempBook> listener = events::add;
        mutiny.getTriggers().addEntityListener(TempBook.class, listener);
        try {
            int count = await(pool.withTransaction(raw -> Future.fromCompletionStage(
                    mutiny.withConnection(new VertxReactiveConnection(raw),
                            bound -> bound.createUpdate(book).set(book.name(), book.name().upper())
                                    .where(book.id().eq(1L)).execute())
                            .subscribeAsCompletionStage()))
                    .toCompletionStage());
            assertEquals(1, count);
            assertEquals(1, events.size());
            assertEquals("original", events.getFirst().getOldEntity().name());
            assertEquals("ORIGINAL", events.getFirst().getNewEntity().name());
        } finally {
            mutiny.getTriggers().removeEntityListener(TempBook.class, listener);
        }

        var delete = mutiny.createDelete(book).setMode(DeleteMode.PHYSICAL)
                .where(book.id().eq(1L)).execute();
        assertEquals("ORIGINAL", await(mutiny.findById(TempBook.class, 1L).subscribeAsCompletionStage()).name());
        assertEquals(1, await(delete.subscribeAsCompletionStage()));
        assertEquals(0, await(delete.subscribeAsCompletionStage()));
    }
}
