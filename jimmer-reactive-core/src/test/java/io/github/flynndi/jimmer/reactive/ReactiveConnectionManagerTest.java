package io.github.flynndi.jimmer.reactive;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class ReactiveConnectionManagerTest {

    private final RecordingManager manager = new RecordingManager();
    private final ReactiveConnection existing = new ReactiveConnection() {};

    @Test
    void explicitConnectionRemainsCallerOwned() {
        var pending = new CompletableFuture<String>();
        var result = manager.execute(existing, connection -> {
            assertSame(existing, connection);
            return pending;
        });

        assertFalse(result.toCompletableFuture().isDone());
        assertEquals(0, manager.acquired);
        assertEquals(0, manager.released);

        pending.complete("done");
        assertEquals("done", result.toCompletableFuture().resultNow());
        assertEquals(0, manager.acquired);
        assertEquals(0, manager.released);
    }

    @Test
    void failedWorkDoesNotReleaseExplicitConnection() {
        var failure = new IllegalStateException("query failed");
        var result = manager.execute(existing, connection -> CompletableFuture.failedFuture(failure));

        assertSame(failure, result.toCompletableFuture().exceptionNow());
        assertEquals(0, manager.acquired);
        assertEquals(0, manager.released);
    }

    @Test
    void thrownWorkDoesNotReleaseExplicitConnection() {
        var failure = new IllegalStateException("query failed");
        var result = manager.execute(existing, connection -> { throw failure; });

        assertSame(failure, result.toCompletableFuture().exceptionNow());
        assertEquals(0, manager.acquired);
        assertEquals(0, manager.released);
    }

    @Test
    void nestedWorkReusesTheOuterConnection() {
        var result = manager.execute(null, outer -> manager.execute(outer, inner -> {
            assertSame(outer, inner);
            return CompletableFuture.completedFuture(inner);
        }));
        assertSame(manager.connection, result.toCompletableFuture().resultNow());
        assertEquals(1, manager.acquired);
        assertEquals(1, manager.released);
    }

    private static final class RecordingManager implements ReactiveConnectionManager {

        final ReactiveConnection connection = new ReactiveConnection() {};
        int acquired;
        int released;

        @Override
        public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
            acquired++;
            return work.apply(connection).whenComplete((value, error) -> released++);
        }
    }
}
