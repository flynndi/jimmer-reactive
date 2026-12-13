package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeProps;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

class ChildFetchTest {

    private final PendingTreeConnection connection = new PendingTreeConnection();
    private final TreeNodeTable node = TreeNodeTable.$;

    @Test
    void groupsByParentAndRetainsRootAndSiblingOrder() {
        var fetcher = TreeNodeFetcher.$.name().childNodes(TreeNodeFetcher.$.name());
        var client = PendingTreeConnection.builder(connection).setDefaultBatchSize(1).setDefaultListBatchSize(2).build();
        var result = client.createQuery(node)
                .orderBy(node.id().desc()).select(node.fetch(fetcher)).execute().toCompletableFuture();
        connection.reply(row(9L, "last"), row(2L, "first"), row(1L, "empty"));
        connection.reply(row(2L, 3L, "A"), row(9L, 4L, "B"), row(2L, 5L, "C"));
        connection.reply();

        assertEquals(List.of(List.of(), List.of(9L, 2L), List.of(1L)), connection.bindings);
        var roots = result.resultNow();
        assertEquals(List.of(9L, 2L, 1L), roots.stream().map(TreeNode::id).toList());
        assertEquals("B", roots.get(0).childNodes().getFirst().name());
        assertEquals(List.of("A", "C"), roots.get(1).childNodes().stream().map(TreeNode::name).toList());
        assertTrue(roots.get(2).childNodes().isEmpty());
        assertFalse(ImmutableObjects.isLoaded(roots.get(0), TreeNodeProps.PARENT));
        assertFalse(ImmutableObjects.isLoaded(roots.get(0).childNodes().getFirst(), TreeNodeProps.CHILD_NODES));
    }

    @Test
    void idOnlyChildrenOfOneParentDoNotRequireAGroupingColumn() {
        var result = PendingTreeConnection.client(connection).createQuery(node)
                .select(node.fetch(TreeNodeFetcher.$.childNodes())).execute().toCompletableFuture();
        connection.reply(row(1L));
        connection.reply(row(2L), row(9L));
        var children = result.resultNow().getFirst().childNodes();
        assertEquals(List.of(2L, 9L), children.stream().map(TreeNode::id).toList());
        assertFalse(ImmutableObjects.isLoaded(children.getFirst(), TreeNodeProps.NAME));
    }
}
