package io.github.flynndi.jimmer.reactive.spring.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.Page;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class SubscriptionCancellationTest {

    private final List<String> events = new ArrayList<>();
    private final CompletableFuture<ReactiveConnection> acquired = new CompletableFuture<>();
    private final CompletableFuture<ReactiveResultSet> count = new CompletableFuture<>();
    private final CompletableFuture<Void> released = new CompletableFuture<>();
    private final ReactiveConnection connection = new ReactiveConnection() {
        @Override
        public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
            if (sql.contains("count(")) {
                events.add("count");
                return count;
            }
            events.add("data");
            return CompletableFuture.completedFuture(row(42L));
        }

        @Override
        public boolean isTransactionActive() {
            return false;
        }
    };

    @Test
    void lateAcquisitionIsReleasedWithoutSql() {
        StepVerifier.create(page()).thenCancel().verify();
        assertEquals(List.of("acquire", "cancelled"), events);
        assertTrue(acquired.complete(connection));
        assertEquals(List.of("acquire", "cancelled", "release"), events);
        finishRelease();
    }

    @Test
    void cancelledPageDrainsCountAndSkipsDataQuery() {
        acquired.complete(connection);
        StepVerifier.create(page()).thenCancel().verify();
        assertEquals(List.of("acquire", "count", "cancelled"), events);
        assertTrue(count.complete(row(1L)));
        assertEquals(List.of("acquire", "count", "cancelled", "release"), events);
        finishRelease();
    }

    @Test
    void cancellationDuringReleaseLeavesCleanupRunning() {
        acquired.complete(connection);
        count.complete(row(1L));
        StepVerifier.create(page()).thenCancel().verify();
        assertEquals(List.of("acquire", "count", "data", "release", "cancelled"), events);
        finishRelease();
    }

    @Test
    void boundWorkSettlesAfterOuterCancellationWithoutReleasingTheCallersConnection() {
        var client = client();
        var tree = TreeNodeTable.$;
        var page = Mono.fromCompletionStage(
                () -> client.withConnection(connection, bound -> bound.createQuery(tree).select(tree.id()).fetchPage(0, 1)
                        .whenComplete((value, error) -> events.add("settled"))));
        StepVerifier.create(page).thenCancel().verify();
        assertEquals(List.of("count"), events);
        assertTrue(count.complete(row(1L)));
        assertEquals(List.of("count", "settled"), events);
    }

    private ReactiveJSqlClient client() {
        var manager = ReactiveConnectionManager.of(() -> {
            events.add("acquire");
            return acquired;
        }, borrowed -> {
            events.add("release");
            return released.whenComplete((ignored, error) -> events.add("released"));
        });
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(TreeNode.class))
                .setConnectionManager(manager)
                .build();
    }

    private Mono<Page<Long>> page() {
        var tree = TreeNodeTable.$;
        var query = client().createQuery(tree).select(tree.id());
        return Mono.fromCompletionStage(() -> {
            var result = query.fetchPage(0, 1).toCompletableFuture();
            result.whenComplete((page, error) -> events.add(result.isCancelled() ? "cancelled" : "completed"));
            return result;
        });
    }

    private void finishRelease() {
        assertFalse(released.isDone());
        int before = events.size();
        assertTrue(released.complete(null));
        assertEquals(List.of("released"), events.subList(before, events.size()));
    }

    private static ReactiveResultSet row(long value) {
        return new ReactiveResultSet(List.of(index -> value));
    }
}
