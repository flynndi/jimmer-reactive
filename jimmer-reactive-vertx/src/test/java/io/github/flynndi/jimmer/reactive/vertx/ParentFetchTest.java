package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeProps;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

class ParentFetchTest {

    private final PendingTreeConnection connection = new PendingTreeConnection();

    private CompletableFuture<List<TreeNode>> begin() {
        var node = TreeNodeTable.$;
        return PendingTreeConnection.client(connection).createQuery(node)
                .select(node.fetch(TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name())))
                .execute().toCompletableFuture();
    }

    @Test
    void deduplicatesForeignKeysWithoutLosingRowPositions() {
        var result = begin();
        connection.reply(row(11L, 2L), row(12L, null), row(13L, 2L), row(14L, 9L));
        assertFalse(result.isDone());
        assertEquals(List.of(List.of(), List.of(2L, 9L)), connection.bindings);
        connection.reply(row(9L, "Clothing"), row(2L, "Food"));
        var nodes = result.resultNow();
        assertEquals("Food", nodes.get(0).parent().name());
        assertNull(nodes.get(1).parent());
        assertEquals("Food", nodes.get(2).parent().name());
        assertEquals("Clothing", nodes.get(3).parent().name());
        assertEquals(1, connection.releases);
    }

    @Test
    void nullForeignKeysAndEmptyRootsSkipTheSecondQuery() {
        var result = begin();
        connection.reply(row(1L, null));
        var root = result.resultNow().getFirst();
        assertTrue(ImmutableObjects.isLoaded(root, TreeNodeProps.PARENT));
        assertNull(root.parent());
        var empty = begin();
        connection.reply();
        assertTrue(empty.resultNow().isEmpty());
        assertEquals(List.of(List.of(), List.of()), connection.bindings);
        assertEquals(2, connection.releases);
    }
}
