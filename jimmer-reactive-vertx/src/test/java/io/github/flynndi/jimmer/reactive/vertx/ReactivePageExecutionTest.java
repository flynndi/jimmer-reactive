package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

class ReactivePageExecutionTest {

    @Test
    void reversedOffsetCanExceedIntegerRange() {
        var connection = new PendingTreeConnection();
        var tree = TreeNodeTable.$;
        var query = PendingTreeConnection.client(connection).createQuery(tree)
                .orderBy(tree.id()).select(tree.id()).setReverseSortOptimizationEnabled(true);
        var page = query.fetchPage(1_000_000_000, 5).toCompletableFuture();
        connection.reply(row(9_000_000_000L));
        assertEquals(List.of(5, 3_999_999_995L), connection.bindings.getLast());
        assertEquals(0, connection.releases);
        connection.reply(row(5L), row(4L), row(3L), row(2L), row(1L));
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), page.resultNow().getRows());
        assertEquals(1, connection.releases);
    }

    @Test
    void cancelledCountDrainsBeforeReleaseAndNeverStartsDataQuery() {
        var connection = new PendingTreeConnection();
        var tree = TreeNodeTable.$;
        var query = PendingTreeConnection.client(connection).createQuery(tree).select(tree.id());
        var page = query.fetchPage(0, 3).toCompletableFuture();
        assertTrue(page.cancel(false));
        assertEquals(0, connection.releases);
        connection.reply(row(15L));
        assertEquals(List.of(List.of()), connection.bindings);
        assertEquals(1, connection.releases);
    }
}
