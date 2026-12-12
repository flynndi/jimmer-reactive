package io.github.flynndi.jimmer.reactive.quarkus.it;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@QuarkusTest
class MutinyPostgresTest extends BookTestSupport {

    @Inject MutinyJSqlClient mutiny;

    @Test
    void readsTheSavedRowAndReexecutesTheDslOnResubscription() throws Exception {
        await(pool.query("alter table pg_temp.jimmer_book add primary key (id)").execute().toCompletionStage());
        var book = BookTable.$;
        var names = mutiny.execute(sql -> sql.createQuery(book).orderBy(book.id()).select(book.name()).execute());
        var input = BookDraft.$.produce(d -> d.setId(2L).setName("Mutiny"));
        var savedBook = mutiny.save(input).chain(saved ->
                mutiny.findById(BookFetcher.$.name(), saved.getModifiedEntity().id()));

        assertEquals(List.of("original"), await(names.subscribeAsCompletionStage()));
        assertNull(await(mutiny.findById(Book.class, 2L).subscribeAsCompletionStage()));
        assertEquals("Mutiny", await(savedBook.subscribeAsCompletionStage()).name());
        assertEquals(List.of("original", "Mutiny"), await(names.subscribeAsCompletionStage()));
    }
}
