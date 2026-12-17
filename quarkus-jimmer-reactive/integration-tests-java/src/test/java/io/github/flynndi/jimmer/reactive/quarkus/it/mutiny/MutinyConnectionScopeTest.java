package io.github.flynndi.jimmer.reactive.quarkus.it.mutiny;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.smallrye.mutiny.Context;
import io.smallrye.mutiny.Uni;

class MutinyConnectionScopeTest {
    private final List<CompletableFuture<ReactiveResultSet>> reads = new ArrayList<>();
    private final ReactiveConnection connection = new ReactiveConnection() {
        public CompletableFuture<ReactiveResultSet> select(String sql, List<Object> args) {
            var rows = new CompletableFuture<ReactiveResultSet>();
            reads.add(rows);
            return rows;
        }

        public boolean isTransactionActive() {
            return true;
        }
    };
    private final MutinyJSqlClient client = new MutinyJSqlClient(ReactiveJSqlClient.newBuilder()
            .setEntityManager(new EntityManager(TempBook.class))
            .setConnectionManager(ReactiveConnectionManager.of(
                    () -> {
                        throw new AssertionError("Borrowed a connection");
                    },
                    c -> {
                        throw new AssertionError("Released the caller's connection");
                    }))
            .build());

    @Test
    void eachSubscriberGetsItsContextAndItsOwnBoundClient() {
        var subscriberName = new Object();
        var clients = new ArrayList<MutinyJSqlClient>();
        var operation = client.withConnection(connection, bound -> {
            clients.add(bound);
            return bound.findById(TempBook.class, 1L).chain(
                    () -> Uni.createFrom().context(context -> Uni.createFrom().item(context.<String> get(subscriberName))));
        });
        assertTrue(clients.isEmpty());
        var first = operation.subscribeAsCompletionStage(Context.of(subscriberName, "first"));
        var second = operation.subscribeAsCompletionStage(Context.of(subscriberName, "second"));
        assertNotSame(clients.getFirst(), clients.getLast());
        reads.get(1).complete(new ReactiveResultSet(List.of()));
        assertEquals("second", second.resultNow());
        assertFalse(first.isDone());
        assertExpired(clients.getLast());
        reads.get(0).complete(new ReactiveResultSet(List.of()));
        assertEquals("first", first.resultNow());
        assertExpired(clients.getFirst());
        assertEquals(2, reads.size());
    }

    @Test
    void callbackFailureClosesTheScopeAndRetainsTheCause() {
        var scoped = new AtomicReference<MutinyJSqlClient>();
        var failure = new IllegalArgumentException("callback");
        var failed = client.withConnection(connection, bound -> {
            scoped.set(bound);
            return Uni.createFrom().failure(failure);
        }).subscribeAsCompletionStage();
        assertSame(failure, failed.exceptionNow());
        assertExpired(scoped.get());
        assertTrue(reads.isEmpty());
    }

    @Test
    void cancellationStopsTheCallbackAndLeavesSubmittedDriverWorkAlone() {
        var scoped = new AtomicReference<MutinyJSqlClient>();
        var cancelled = new AtomicBoolean();
        var result = client.withConnection(connection, bound -> {
            scoped.set(bound);
            return bound.findById(TempBook.class, 1L).chain(() -> bound.findById(TempBook.class, 2L))
                    .onCancellation().invoke(() -> cancelled.set(true));
        }).subscribeAsCompletionStage();
        assertEquals(1, reads.size());
        assertTrue(result.cancel(false));
        assertTrue(cancelled.get());
        assertFalse(reads.getFirst().isDone());
        reads.getFirst().complete(new ReactiveResultSet(List.of()));
        assertExpired(scoped.get());
        assertEquals(1, reads.size());
    }

    private static void assertExpired(MutinyJSqlClient client) {
        var failure = client.getEntities().findById(TempBook.class, 1L).subscribeAsCompletionStage().exceptionNow();
        assertInstanceOf(IllegalStateException.class, failure);
        assertTrue(failure.getMessage().contains("callback has completed"));
    }
}
