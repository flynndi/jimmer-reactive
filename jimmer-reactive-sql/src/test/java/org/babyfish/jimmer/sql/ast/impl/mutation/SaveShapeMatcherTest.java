package org.babyfish.jimmer.sql.ast.impl.mutation;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.model.*;
import org.junit.jupiter.api.Test;

class SaveShapeMatcherTest {

    @Test
    void keepsTheIdViewAndHidesItsImplicitAssociation() {
        UUID storeId = UUID.randomUUID();
        BookStore store = BookStoreDraft.$.produce(d -> d.setId(storeId));
        Book book = BookDraft.$.produce(d -> d.setId(UUID.randomUUID()).setName("book").setStore(store));

        Book projected = SaveShapeMatcher.project(book, BookFetcher.$.storeId(), field -> true);

        assertNotNull(projected);
        assertEquals(storeId, projected.storeId());
        assertTrue(((ImmutableSpi) projected).__isVisible("storeId"));
        assertFalse(((ImmutableSpi) projected).__isVisible("store"));
        assertFalse(ImmutableObjects.isLoaded(projected.store(), BookStoreProps.NAME));
        assertEquals("book", book.name());

        Book rich = BookDraft.$.produce(book, d -> d.store(true).setName("north"));
        assertNull(SaveShapeMatcher.project(rich, BookFetcher.$.storeId(), field -> true));
        assertEquals("north", rich.store().name());
    }
}
