package io.github.flynndi.jimmer.reactive.vertx;

import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

class ParentBatchTest {

    private final PendingTreeConnection connection = new PendingTreeConnection();

    private CompletableFuture<List<TreeNode>> begin() {
        var node = TreeNodeTable.$;
        var fetcher = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name(), cfg -> cfg.batch(2));
        var result = PendingTreeConnection.client(connection).createQuery(node)
                .select(node.fetch(fetcher)).execute().toCompletableFuture();
        connection.reply(row(11L, 1L), row(12L, 2L), row(13L, 3L), row(14L, 4L), row(15L, 5L));
        assertEquals(List.of(List.of(), List.of(1L, 2L)), connection.bindings);
        assertFalse(result.isDone());
        connection.reply(row(2L, "b"), row(1L, "a"));
        assertEquals(List.of(List.of(), List.of(1L, 2L), List.of(3L, 4L)), connection.bindings);
        assertEquals(0, connection.releases);
        return result;
    }

    @Test
    void waitsForEachBatchAndMergesById() {
        var result = begin();
        connection.reply(row(4L, "d"), row(3L, "c"));
        assertEquals(List.of(5L), connection.bindings.getLast());
        assertFalse(result.isDone());
        connection.reply(row(5L, "e"));
        assertEquals(List.of("a", "b", "c", "d", "e"),
                result.resultNow().stream().map(node -> node.parent().name()).toList());
        assertEquals(4, connection.bindings.size());
        assertEquals(1, connection.releases);
    }

    @Test
    void secondBatchFailureStopsBeforeTheThird() {
        var result = begin();
        var failure = new IllegalStateException("second batch failed");
        connection.reject(failure);
        assertSame(failure, result.exceptionNow());
        assertEquals(3, connection.bindings.size());
        assertEquals(1, connection.releases);
    }
}
