package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.client;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
class MutinyPostgresTest extends BookTestSupport {

    @Inject
    MutinyJSqlClient mutiny;

    @Test
    void insertFromSelectAndReturningAreColdAcrossSubscriptions() throws Exception {
        await(pool.query("alter table pg_temp.jimmer_book add primary key (id)").execute().toCompletionStage());
        var book = TempBookTable.$;
        var source = mutiny.createBaseQuery(book).where(book.id().eq(1L))
                .addSelect(book.id().plus(1L)).addSelect(book.name()).asBaseTable();
        var copy = mutiny.createInsert(book, source)
                .set(book.id(), source.get_1()).set(book.name(), source.get_2())
                .onConflictDoNothing(book.id()).returning(book.id()).execute();

        assertNull(await(mutiny.findById(TempBook.class, 2L).subscribeAsCompletionStage()));
        assertEquals(List.of(2L), await(copy.subscribeAsCompletionStage()));
        assertTrue(await(copy.subscribeAsCompletionStage()).isEmpty());
        var updated = mutiny.createBaseQuery(book).where(book.id().eq(2L))
                .addSelect(book.id()).addSelect(book.name().upper()).asBaseTable();
        var upsert = mutiny.createUpsert(book, updated).key(book.id(), updated.get_1())
                .merge(book.name(), updated.get_2()).execute();
        assertEquals(1, await(upsert.subscribeAsCompletionStage()));
        var rows = mutiny.createBaseQuery(book).addSelect(book.name()).asCteBaseTable();
        assertEquals(List.of("ORIGINAL"), await(mutiny.createQuery(rows).where(rows.get_1().eq("ORIGINAL"))
                .select(rows.get_1()).execute().subscribeAsCompletionStage()));
    }

    @Test
    void readsTheSavedRowAndReexecutesTheDslOnResubscription() throws Exception {
        await(pool.query("alter table pg_temp.jimmer_book add primary key (id)").execute().toCompletionStage());
        var book = TempBookTable.$;
        var names = mutiny.execute(sql -> sql.createQuery(book).orderBy(book.id()).select(book.name()).execute());
        var input = TempBookDraft.$.produce(d -> d.setId(2L).setName("Mutiny"));
        var savedBook = mutiny.save(input)
                .chain(saved -> mutiny.findById(TempBookFetcher.$.name(), saved.getModifiedEntity().id()));

        assertEquals(List.of("original"), await(names.subscribeAsCompletionStage()));
        assertNull(await(mutiny.findById(TempBook.class, 2L).subscribeAsCompletionStage()));
        assertEquals("Mutiny", await(savedBook.subscribeAsCompletionStage()).name());
        assertEquals(List.of("original", "Mutiny"), await(names.subscribeAsCompletionStage()));
    }
}
