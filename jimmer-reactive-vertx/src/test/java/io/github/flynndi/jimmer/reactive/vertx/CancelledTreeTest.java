package io.github.flynndi.jimmer.reactive.vertx;

import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

class CancelledTreeTest {

    @Test
    void cancellationDrainsTheFirstBatchWithoutMappingOrDispatchingTheNext() {
        var connection = new PendingTreeConnection();
        var node = TreeNodeTable.$;
        var fetcher = TreeNodeFetcher.$.name().childNodes(TreeNodeFetcher.$.name(), cfg -> cfg.batch(2));
        var query = PendingTreeConnection.client(connection).createQuery(node).select(node.fetch(fetcher));
        var result = query.execute().toCompletableFuture();
        connection.reply(row(1L, "one"), row(2L, "two"), row(3L, "three"));
        assertEquals(List.of(List.of(), List.of(1L, 2L)), connection.bindings);

        assertTrue(result.cancel(false));
        assertEquals(0, connection.releases);
        var reads = new AtomicInteger();
        connection.reply(index -> {
            reads.incrementAndGet();
            return fail("Cancelled batch should not be mapped");
        });
        assertEquals(0, reads.get());
        assertEquals(2, connection.bindings.size());
        assertEquals(1, connection.releases);
        assertTrue(result.isCancelled());

        var next = query.execute().toCompletableFuture();
        connection.reply(row(3L, "fresh"));
        assertEquals(List.of(3L), connection.bindings.getLast());
        connection.reply(row(4L, "child"));
        assertEquals("child", next.resultNow().getFirst().childNodes().getFirst().name());
        assertEquals(4, connection.bindings.size());
        assertEquals(2, connection.releases);
    }

    @Test
    void cancellingTheBoundCallbackAlsoStopsChildBatches() {
        var connection = new PendingTreeConnection();
        var node = TreeNodeTable.$;
        var fetcher = TreeNodeFetcher.$.name().recursiveChildNodes(cfg -> cfg.depth(2));
        var client = PendingTreeConnection.client(connection);
        var result = client.withConnection(connection,
                bound -> bound.createQuery(node).select(node.fetch(fetcher)).execute()).toCompletableFuture();
        connection.reply(row(1L, "root"));
        assertTrue(result.cancel(false));
        connection.reply(row(2L, "child"));
        assertEquals(List.of(List.of(), List.of(1L)), connection.bindings);
        assertEquals(0, connection.releases);
    }
}
