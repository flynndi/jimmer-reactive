package io.github.flynndi.jimmer.reactive;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

class ConnectionFailureTest {

    private final ReactiveConnection connection = new StubConnection();
    private final IllegalStateException failure = new IllegalStateException("failed");
    private final List<ReactiveConnection> releases = new ArrayList<>();
    private final CompletableFuture<Void> released = new CompletableFuture<>();

    @Test
    void completionCallbacksSeeTheOriginalFailureOnEveryEntryPoint() {
        released.complete(null);
        var manager = manager();
        var failed = CompletableFuture.failedFuture(failure);
        for (var result : List.of(
                manager.execute(c -> failed),
                manager.execute(null, c -> failed),
                manager.execute(connection, c -> failed),
                manager.executeCancellable(null, (c, cancelled) -> failed),
                manager.executeCancellable(connection, (c, cancelled) -> failed))) {
            var observed = new AtomicReference<Throwable>();
            result.whenComplete((value, error) -> observed.set(error));
            assertSame(failure, observed.get());
            assertSame(failure, result.handle((value, error) -> error).toCompletableFuture().resultNow());
        }
    }

    @Test
    void factoryRejectsNullWorkBeforeBorrowing() {
        var manager = ReactiveConnectionManager.of(() -> fail("Unexpected acquisition"), this::release);
        assertThrows(NullPointerException.class, () -> manager.execute(null));
        assertThrows(NullPointerException.class, () -> manager.execute(null, null));
        assertThrows(NullPointerException.class, () -> manager.executeCancellable(null, null));
        assertTrue(releases.isEmpty());
    }

    @Test
    void acquisitionThrowsBeforeReturningAStage() {
        assertAcquisitionFailure(() -> {
            throw failure;
        });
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
        var result = manager().execute(c -> {
            throw failure;
        });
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
