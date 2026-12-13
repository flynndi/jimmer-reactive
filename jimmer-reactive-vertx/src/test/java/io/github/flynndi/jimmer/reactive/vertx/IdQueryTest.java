package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;

import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.junit.jupiter.api.Test;

class IdQueryTest {

    @Test
    void skipsEmptyInputsAndRejectsInvalidKeysBeforeBorrowing() {
        var client = PendingTreeConnection.client();
        var fetcher = TreeNodeFetcher.$.name();
        assertTrue(client.findByIds(TreeNode.class, List.of()).toCompletableFuture().resultNow().isEmpty());
        assertTrue(client.findByIds(fetcher, Arrays.asList(null, null)).toCompletableFuture().resultNow().isEmpty());
        assertTrue(client.findMapByIds(TreeNode.class, List.of()).toCompletableFuture().resultNow().isEmpty());
        assertTrue(client.findMapByIds(fetcher, Arrays.asList(null, null)).toCompletableFuture().resultNow().isEmpty());
        assertNull(client.findById(TreeNode.class, null).toCompletableFuture().resultNow());
        assertInstanceOf(EmptyResultException.class,
                client.findOneById(fetcher, null).toCompletableFuture().exceptionNow());
        assertInstanceOf(IllegalArgumentException.class,
                client.findById(TreeNode.class, List.of(1L)).toCompletableFuture().exceptionNow());
        assertInstanceOf(IllegalArgumentException.class,
                client.findByIds(fetcher, List.of(1L, "bad")).toCompletableFuture().exceptionNow());
    }

    @Test
    void indexesRowsInResultOrderRatherThanInputOrder() {
        var connection = new PendingTreeConnection();
        var client = PendingTreeConnection.client(connection);
        var result = client.findMapByIds(TreeNodeFetcher.$.name(), List.of(1L, 2L, 3L, 1L)).toCompletableFuture();
        assertEquals(List.of(List.of(1L, 2L, 3L)), connection.bindings);
        connection.reply(PendingTreeConnection.row(3L, "C"), PendingTreeConnection.row(1L, "A"));
        var rows = result.resultNow();
        assertInstanceOf(LinkedHashMap.class, rows);
        assertEquals(List.of(3L, 1L), List.copyOf(rows.keySet()));
        assertEquals("C", rows.get(3L).name());
        assertEquals(1, connection.releases);
    }

    @Test
    void cancellationBeforeTheRootReplySkipsTheParentLookup() {
        var connection = new PendingTreeConnection();
        var fetcher = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name());
        var entities = PendingTreeConnection.client(connection).getEntities();
        var result = entities.findById(fetcher, 11L).toCompletableFuture();
        assertTrue(result.cancel(false));
        assertEquals(0, connection.releases);
        connection.reply(PendingTreeConnection.row(11L, 2L));
        assertEquals(List.of(List.of(11L)), connection.bindings);
        assertEquals(1, connection.releases);
    }

    @Test
    void emptyLookupStillChecksTheConnectionScope() {
        var client = PendingTreeConnection.client();
        var bound = client
                .withConnection(new PendingTreeConnection(), boundClient -> completedFuture(boundClient.getEntities()))
                .toCompletableFuture().resultNow();
        assertInstanceOf(IllegalStateException.class,
                bound.findByIds(TreeNode.class, List.of()).toCompletableFuture().exceptionNow());
        assertInstanceOf(IllegalStateException.class,
                bound.forUpdate().findMapByIds(TreeNode.class, List.of()).toCompletableFuture().exceptionNow());
    }
}
