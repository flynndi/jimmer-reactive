package io.github.flynndi.jimmer.reactive;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

class ConnectionFailureTest {

    private final ReactiveConnection connection = new ReactiveConnection() {};
    private final IllegalStateException failure = new IllegalStateException("failed");
    private final List<ReactiveConnection> releases = new ArrayList<>();
    private final CompletableFuture<Void> released = new CompletableFuture<>();

    @Test
    void acquisitionThrowsBeforeReturningAStage() {
        assertAcquisitionFailure(() -> { throw failure; });
    }

    @Test
    void acquisitionStageFails() {
        assertAcquisitionFailure(() -> CompletableFuture.failedFuture(failure));
    }

    private void assertAcquisitionFailure(Supplier<CompletionStage<ReactiveConnection>> acquire) {
        var manager = ReactiveConnectionManager.of(acquire, this::release);
        var result = manager.execute(c -> fail("Work must not run after failed acquisition"));

        assertTrue(releases.isEmpty());
        assertSame(failure, result.toCompletableFuture().exceptionNow());
    }

    @Test
    void missingConnectionDoesNotRunWorkOrRelease() {
        var manager = ReactiveConnectionManager.of(() -> CompletableFuture.completedFuture(null), this::release);
        var result = manager.execute(c -> fail("Work requires a connection"));

        assertInstanceOf(NullPointerException.class, result.toCompletableFuture().exceptionNow());
        assertTrue(releases.isEmpty());
    }

    @Test
    void missingWorkStageStillReleasesTheConnection() {
        var result = manager().execute(c -> null);
        assertFalse(result.toCompletableFuture().isDone());
        released.complete(null);
        assertInstanceOf(NullPointerException.class, result.toCompletableFuture().exceptionNow());
        assertEquals(List.of(connection), releases);
    }

    @Test
    void workThrowsBeforeReturningAStage() {
        var result = manager().execute(c -> { throw failure; });
        assertFailureAfterRelease(result);
    }

    @Test
    void workFailsAfterReturningAStage() {
        var work = new CompletableFuture<String>();
        var result = manager().execute(c -> work);
        assertTrue(releases.isEmpty());

        work.completeExceptionally(failure);
        assertFailureAfterRelease(result);
    }

    private void assertFailureAfterRelease(CompletionStage<?> result) {
        assertEquals(List.of(connection), releases);
        assertFalse(result.toCompletableFuture().isDone());
        released.complete(null);
        assertSame(failure, result.toCompletableFuture().exceptionNow());
        assertEquals(List.of(connection), releases);
    }

    private ReactiveConnectionManager manager() {
        return ReactiveConnectionManager.of(() -> CompletableFuture.completedFuture(connection), this::release);
    }

    private CompletionStage<Void> release(ReactiveConnection borrowed) {
        releases.add(borrowed);
        return released;
    }
}
