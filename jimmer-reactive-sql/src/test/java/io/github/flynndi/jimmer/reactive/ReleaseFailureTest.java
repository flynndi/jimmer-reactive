package io.github.flynndi.jimmer.reactive;

import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.junit.jupiter.api.Test;

class ReleaseFailureTest {

    private final ReactiveConnection connection = new StubConnection();
    private final RuntimeException workFailure = new IllegalStateException("work");
    private final RuntimeException releaseFailure = new IllegalStateException("release");
    private final CompletableFuture<Void> release = new CompletableFuture<>();
    private final ReactiveConnectionManager manager = ReactiveConnectionManager.of(
            () -> CompletableFuture.completedFuture(connection), c -> release);

    @Test
    void reportsReleaseFailureAfterSuccessfulWork() {
        var result = manager.execute(c -> CompletableFuture.completedFuture("done"));
        release.completeExceptionally(releaseFailure);
        assertSame(releaseFailure, result.toCompletableFuture().exceptionNow());
    }

    @Test
    void keepsWorkFailureWhenReleaseAlsoFails() {
        var result = manager.execute(c -> CompletableFuture.failedFuture(new CompletionException(workFailure)));
        assertFalse(result.toCompletableFuture().isDone());
        release.completeExceptionally(new CompletionException(releaseFailure));

        assertSame(workFailure, result.toCompletableFuture().exceptionNow());
        assertArrayEquals(new Throwable[] { releaseFailure }, workFailure.getSuppressed());
    }

    @Test
    void synchronousReleaseFailureIsSuppressed() {
        var throwing = ReactiveConnectionManager.of(
                () -> CompletableFuture.completedFuture(connection),
                c -> {
                    throw releaseFailure;
                });
        var result = throwing.execute(c -> {
            throw workFailure;
        });
        assertSame(workFailure, result.toCompletableFuture().exceptionNow());
        assertArrayEquals(new Throwable[] { releaseFailure }, workFailure.getSuppressed());
    }

    @Test
    void neverSuppressesAnExceptionOnItself() {
        var result = manager.execute(c -> CompletableFuture.failedFuture(workFailure));
        release.completeExceptionally(workFailure);
        assertSame(workFailure, result.toCompletableFuture().exceptionNow());
        assertEquals(0, workFailure.getSuppressed().length);
    }
}
