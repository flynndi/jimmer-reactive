package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeProps;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

class RecursiveFetchTest {

    @Test
    void zeroDepthAllowsOrderingWithoutLoadingChildren() {
        var connection = new PendingTreeConnection();
        var node = TreeNodeTable.$;
        var tree = TreeNodeFetcher.$.name()
                .recursiveChildNodes(cfg -> cfg.depth(0).filter(args -> args.orderBy(args.getTable().id())));
        var result = PendingTreeConnection.client(connection).createQuery(node)
                .select(node.fetch(tree)).execute().toCompletableFuture();
        connection.reply(row(1L, "root"));
        assertFalse(ImmutableObjects.isLoaded(result.resultNow().getFirst(), TreeNodeProps.CHILD_NODES));
        assertEquals(1, connection.bindings.size());
    }

    @Test
    void recursesInOwnerOrderAndLeavesTheLastLevelUnloaded() {
        var connection = new PendingTreeConnection();
        var node = TreeNodeTable.$;
        var tree = TreeNodeFetcher.$.name().recursiveChildNodes(cfg -> cfg.depth(3).batch(2));
        var result = PendingTreeConnection.client(connection).createQuery(node)
                .select(node.fetch(tree)).execute().toCompletableFuture();
        connection.reply(row(9L, "A"), row(2L, "B"));
        connection.reply(row(2L, 3L, "B1"), row(9L, 10L, "A1"), row(9L, 11L, "A2"));
        assertEquals(List.of(10L, 11L), connection.bindings.getLast());
        connection.reply(row(11L, 12L, "A21"));
        assertEquals(List.of(3L), connection.bindings.getLast());
        connection.reply();
        assertEquals(List.of(12L), connection.bindings.getLast());
        connection.reply(row(13L, "leaf"));

        var roots = result.resultNow();
        var siblings = roots.getFirst().childNodes();
        assertTrue(siblings.getFirst().childNodes().isEmpty());
        assertTrue(roots.getLast().childNodes().getFirst().childNodes().isEmpty());
        var leaf = siblings.getLast().childNodes().getFirst().childNodes().getFirst();
        assertEquals("leaf", leaf.name());
        assertFalse(ImmutableObjects.isLoaded(leaf, TreeNodeProps.CHILD_NODES));
        assertEquals(5, connection.bindings.size());
    }
}
