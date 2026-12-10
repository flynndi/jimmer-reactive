package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.*;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

/** One pending statement per lease. Tests complete it on the calling thread. */
final class PendingTreeConnection implements ReactiveConnection {

    final List<List<Object>> bindings = new ArrayList<>();
    int releases;
    private CompletableFuture<ReactiveResultSet> pending;

    static ReactiveJSqlClient client(PendingTreeConnection... connections) {
        return builder(connections).build();
    }

    static ReactiveJSqlClient.Builder builder(PendingTreeConnection... connections) {
        var available = new ArrayDeque<>(List.of(connections));
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(TreeNode.class))
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> completedFuture(available.remove()),
                        connection -> {
                            connection.releases++;
                            assertTrue(connection.pending.isDone(), "Released with a query in flight");
                            available.add(connection);
                            return completedFuture(null);
                        }
                ));
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        bindings.add(args);
        assertTrue(pending == null || pending.isDone(), "Overlapping queries on one connection");
        pending = new CompletableFuture<>();
        return pending;
    }

    @Override
    public boolean isTransactionActive() {
        return false;
    }

    static ReactiveResultSet.Row row(Object... values) {
        return index -> values[index];
    }

    void reply(ReactiveResultSet.Row... rows) {
        assertTrue(pending.complete(new ReactiveResultSet(List.of(rows))));
    }

    void reject(Throwable failure) {
        assertTrue(pending.completeExceptionally(failure));
    }
}
