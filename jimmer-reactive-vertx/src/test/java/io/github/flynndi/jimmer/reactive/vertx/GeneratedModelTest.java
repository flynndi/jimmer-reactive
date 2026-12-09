package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.vertx.model.Book;
import io.github.flynndi.jimmer.reactive.vertx.model.BookDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.BookFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;
import org.babyfish.jimmer.sql.ast.table.spi.AbstractTypedTable;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class GeneratedModelTest {

    @Test
    void generatedModelBuildsAnEntityAndFetcherAgainstOneSqlLibrary() throws IOException {
        var loader = Book.class.getClassLoader();
        var resources = loader.getResources(
                AbstractTypedTable.class.getName().replace('.', '/') + ".class"
        );
        assertEquals(1, Collections.list(resources).size());

        Book book = BookDraft.$.produce(draft -> draft.setId(1L).setName("Jimmer"));
        assertEquals("Jimmer", book.name());

        var fetcher = BookFetcher.$.name();
        assertEquals(Set.of("id", "name"), fetcher.getFieldMap().keySet());
        assertNotNull(BookTable.$.fetch(fetcher));
    }
}
