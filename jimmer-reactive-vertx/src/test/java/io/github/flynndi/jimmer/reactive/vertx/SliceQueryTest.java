package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

class SliceQueryTest {

    @Test
    void rejectsInvalidWindowBeforeBorrowingAConnection() {
        var table = TreeNodeTable.$;
        var query = PendingTreeConnection.client().createQuery(table).select(table.id());

        assertInstanceOf(IllegalArgumentException.class, query.fetchSlice(0, 0).toCompletableFuture().exceptionNow());
        assertInstanceOf(IllegalArgumentException.class, query.fetchSlice(1, -1).toCompletableFuture().exceptionNow());
        assertInstanceOf(IllegalArgumentException.class,
                query.fetchSlice(Integer.MAX_VALUE, 0).toCompletableFuture().exceptionNow());
    }

    @Test
    void cancellingSliceSkipsAssociationLoadingAndWaitsForRootQueryBeforeRelease() {
        var connection = new PendingTreeConnection();
        var table = TreeNodeTable.$;
        var fetcher = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name());
        var result = PendingTreeConnection.client(connection)
                .createQuery(table).select(table.fetch(fetcher)).fetchSlice(2, 0).toCompletableFuture();

        assertTrue(result.cancel(false));
        assertEquals(0, connection.releases);
        connection.reply(PendingTreeConnection.row(11L, 2L));
        assertEquals(List.of(List.of(3)), connection.bindings);
        assertEquals(1, connection.releases);
    }
}
