package io.github.flynndi.jimmer.reactive.vertx;

import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

class UnionGuardTest {

    @Test
    void rejectsIncompatibleSelectionsAndConnectionScopesBeforeExecution() {
        var connection = new PendingTreeConnection();
        var client = PendingTreeConnection.client(connection);
        var other = PendingTreeConnection.client(connection);
        var node = TreeNodeTable.$;
        var ids = client.createQuery(node).select(node.id());
        assertThrows(IllegalArgumentException.class, () -> ids.union(other.createQuery(node).select(node.id())));
        client.withConnection(connection, bound -> {
            var branch = bound.createQuery(node).select(node.id());
            assertThrows(IllegalArgumentException.class, () -> ids.unionAll(branch));
            return completedFuture(null);
        }).toCompletableFuture().resultNow();

        var idOnly = client.createQuery(node).select(node.fetch(TreeNodeFetcher.$));
        var named = client.createQuery(node).select(node.fetch(TreeNodeFetcher.$.name()));
        assertThrows(IllegalArgumentException.class, () -> idOnly.union(named));
        assertTrue(connection.bindings.isEmpty());
    }
}
