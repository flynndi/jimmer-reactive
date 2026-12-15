// Jimmer Reactive: Verify the reader cache through independent reactive clients.
package org.babyfish.jimmer.sql.runtime;

import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.babyfish.jimmer.sql.model.dto.BookNameView;
import org.babyfish.jimmer.sql.model.dto.BookViewForTupleTest;
import org.junit.jupiter.api.Test;

class ReaderCacheTest {

    @Test
    void testViewReaderIsCachedByClientAndViewType() {
        var client = SqlTestClients.forPlanning();
        var metadata = DtoMetadata.of(BookViewForTupleTest.class);
        var reader = client.getViewReader(metadata);
        assertSame(reader, client.getViewReader(metadata));
        assertNotSame(reader, client.getViewReader(DtoMetadata.of(BookNameView.class)));
        assertNotSame(reader, SqlTestClients.forPlanning().getViewReader(metadata));
    }
}
