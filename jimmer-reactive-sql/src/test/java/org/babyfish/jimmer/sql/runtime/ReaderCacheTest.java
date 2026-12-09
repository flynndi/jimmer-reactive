// Jimmer Reactive: Use the reactive SQL context for in-memory plan and metadata checks.
package org.babyfish.jimmer.sql.runtime;

import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.View;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.babyfish.jimmer.sql.model.Book;
import org.babyfish.jimmer.sql.model.BookFetcher;
import org.babyfish.jimmer.sql.model.dto.BookViewForTupleTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ReaderCacheTest {

    private static ReactiveJSqlClientImplementor client() {
        return SqlTestClients.forPlanning();
    }

    @Test
    public void testViewReaderIsCachedByClientAndViewType() {
        var sqlClient = client();
        DtoMetadata<Book, BookViewForTupleTest> metadata = DtoMetadata.of(BookViewForTupleTest.class);
        Reader<?> reader = sqlClient.getViewReader(metadata);
        Assertions.assertSame(reader, sqlClient.getViewReader(metadata));
        Assertions.assertNotSame(reader, client().getViewReader(metadata));
    }

    @Test
    public void testGeneratedMetadataContainsDtoType() {
        Assertions.assertSame(
                BookViewForTupleTest.class,
                BookViewForTupleTest.METADATA.getDtoType()
        );
    }

    @Test
    public void testMetadataCreatedByOldGeneratorIsResolvedByDtoType() {
        Assertions.assertNull(LegacyBookView.METADATA.getDtoType());

        DtoMetadata<Book, LegacyBookView> metadata = DtoMetadata.of(LegacyBookView.class);

        Assertions.assertNotSame(LegacyBookView.METADATA, metadata);
        Assertions.assertSame(LegacyBookView.class, metadata.getDtoType());
    }

    public static class LegacyBookView implements View<Book> {

        public static final DtoMetadata<Book, LegacyBookView> METADATA =
                new DtoMetadata<>(BookFetcher.$.name(), LegacyBookView::new);

        private final Book book;

        public LegacyBookView(Book book) {
            this.book = book;
        }

        @Override
        public Book toEntity() {
            return book;
        }
    }
}
