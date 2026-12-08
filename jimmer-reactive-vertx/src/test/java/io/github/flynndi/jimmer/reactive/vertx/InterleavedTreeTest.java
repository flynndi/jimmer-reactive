package io.github.flynndi.jimmer.reactive.vertx;

import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

class InterleavedTreeTest {

    @Test
    void failingTheLaterRequestDoesNotDiscardTheFirstRequestsTree() {
        var a = new PendingTreeConnection();
        var b = new PendingTreeConnection();
        var node = TreeNodeTable.$;
        var fetcher = TreeNodeFetcher.$.name().recursiveChildNodes(cfg -> cfg.batch(2).depth(2));
        var query = PendingTreeConnection.client(a, b).createQuery(node).select(node.fetch(fetcher));
        var first = query.execute().toCompletableFuture();
        var second = query.execute().toCompletableFuture();

        // Equal IDs and different values expose accidental sharing of pending associations.
        a.reply(row(1L, "root A"));
        b.reply(row(1L, "root B"));
        a.reply(row(2L, "food A"), row(9L, "clothing A"));
        b.reply(row(2L, "food B"), row(9L, "clothing B"), row(10L, "extra B"));
        var expected = List.of(List.of(), List.of(1L), List.of(2L, 9L));
        assertEquals(expected, a.bindings);
        assertEquals(expected, b.bindings);

        var failure = new IllegalArgumentException("B failed");
        b.reject(failure);
        assertSame(failure, second.exceptionNow());
        assertEquals(1, b.releases);
        assertFalse(first.isDone());
        assertEquals(0, a.releases);

        a.reply(row(2L, 3L, "drinks A"));
        var root = first.resultNow().getFirst();
        assertEquals("root A", root.name());
        var children = root.childNodes();
        assertEquals("food A", children.getFirst().name());
        assertEquals("drinks A", children.getFirst().childNodes().getFirst().name());
        assertEquals("clothing A", children.getLast().name());
        assertTrue(children.getLast().childNodes().isEmpty());
        assertEquals(expected, a.bindings);
        assertEquals(expected, b.bindings);
        assertEquals(1, a.releases);
        assertEquals(1, b.releases);
    }
}
