package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.sql.model.provider.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;

class TransientResolverScopeTest {

    private static final ResolverNodeFetcher RELATED = ResolverNodeFetcher.$.related();

    @Test
    void cancellationStopsNestedQueriesAndLaterBatchesButWaitsForTheResolver() {
        var db = new Database();
        var gate = new CompletableFuture<Void>();
        var seen = new ArrayList<List<Long>>();
        var bound = new AtomicReference<ReactiveJSqlClient>();
        var client = db.client((ids, scoped) -> {
            seen.add(List.copyOf(ids));
            bound.set(scoped);
            return gate.thenCompose(ignored -> scoped.findById(ResolverNodeFetcher.$, 1L))
                    .thenApply(ignored -> Map.of());
        });
        var query = client.findByIds(RELATED, List.of(1L, 2L)).toCompletableFuture();
        assertEquals(List.of(List.of(1L)), seen);
        assertTrue(query.cancel(false));
        assertEquals(0, db.releases);
        gate.complete(null);
        assertEquals(1, db.sql);
        assertEquals(List.of(List.of(1L)), seen);
        assertEquals(1, db.releases);
        assertInstanceOf(IllegalStateException.class, bound.get().findById(RELATED, 1L).toCompletableFuture().exceptionNow());
    }

    @Test
    void aResolverFailureRetainsItsCauseAndClosesTheCallbackScope() {
        for (boolean synchronous : List.of(true, false)) {
            var db = new Database();
            var failure = new IllegalStateException("resolver failure");
            var leaked = new AtomicReference<ReactiveJSqlClient>();
            var client = db.client((ids, scoped) -> {
                leaked.set(scoped);
                if (synchronous)
                    throw failure;
                return CompletableFuture.failedFuture(failure);
            });
            assertSame(failure, client.findById(RELATED, 1L).toCompletableFuture().exceptionNow());
            assertInstanceOf(IllegalStateException.class, leaked.get().findById(RELATED, 1L)
                    .toCompletableFuture().exceptionNow());
            assertEquals(1, db.acquires);
            assertEquals(1, db.releases);
        }
    }

    @Test
    void overlappingResolverKeysFailAndIndependentNestedQueriesShareTheConnection() {
        var db = new Database();
        var client = db.client((ids, scoped) -> scoped.findByIds(RELATED, ids).thenApply(ignored -> Map.of()));
        var failure = client.findById(RELATED, 1L).toCompletableFuture().exceptionNow();
        assertInstanceOf(IllegalStateException.class, failure);
        assertTrue(failure.getMessage().contains("overlapping IDs"));
        assertEquals(1, db.releases);

        var calls = new ArrayList<List<Long>>();
        var nested = db.client((ids, scoped) -> {
            calls.add(List.copyOf(ids));
            if (ids.contains(2L))
                return completedFuture(Map.of());
            return scoped.findById(RELATED, 2L).thenCompose(other -> scoped.findById(ResolverNodeFetcher.$, 1L))
                    .thenApply(row -> Map.of(1L, List.of(row.id())));
        });
        var root = nested.findById(RELATED, 1L).toCompletableFuture().join();
        assertEquals(List.of(1L), root.related().stream().map(ResolverNode::id).toList());
        assertEquals(List.of(List.of(1L), List.of(2L)), calls);
        assertEquals(2, db.acquires);
        assertEquals(2, db.releases);
    }

    private static class Database implements ReactiveConnection {
        int sql;
        int acquires;
        int releases;

        ReactiveJSqlClient client(ReactiveTransientResolver<Long, List<Long>> related) {
            return ReactiveJSqlClient.newBuilder()
                    .setEntityManager(new EntityManager(ResolverNode.class))
                    .setDefaultBatchSize(1)
                    .setConnectionManager(ReactiveConnectionManager.of(() -> {
                        acquires++;
                        return completedFuture(this);
                    }, c -> {
                        releases++;
                        return completedFuture(null);
                    }))
                    .setTransientResolverProvider(new ReactiveTransientResolverProvider() {
                        @Override
                        public ReactiveTransientResolver<?, ?> get(String ref, ReactiveJSqlClient sqlClient) {
                            return related;
                        }
                    }).build();
        }

        @Override
        public boolean isTransactionActive() {
            return false;
        }

        @Override
        public CompletionStage<ReactiveResultSet> select(String statement, List<Object> ids) {
            sql++;
            return completedFuture(new ReactiveResultSet(ids.stream()
                    .map(id -> (ReactiveResultSet.Row) column -> id).toList()));
        }
    }
}
