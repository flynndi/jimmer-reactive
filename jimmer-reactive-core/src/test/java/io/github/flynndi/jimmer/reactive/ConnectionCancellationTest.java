package io.github.flynndi.jimmer.reactive;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class ConnectionCancellationTest {

    private final ReactiveConnection connection = new StubConnection();
    private final CompletableFuture<ReactiveConnection> acquired = new CompletableFuture<>();
    private final CompletableFuture<Void> inFlight = new CompletableFuture<>();
    private final CompletableFuture<Void> released = new CompletableFuture<>();
    private final List<String> events = new ArrayList<>();
    private final ReactiveConnectionManager manager = ReactiveConnectionManager.of(
            () -> acquired,
            borrowed -> {
                assertSame(connection, borrowed);
                events.add("release");
                return released;
            }
    );

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lateConnectionIsReleasedWithoutStartingWork(boolean withSignal) {
        Function<ReactiveConnection, CompletionStage<Void>> work = c -> {
            events.add("work");
            return inFlight;
        };
        var result = (withSignal
                ? manager.executeCancellable(null, (c, cancelled) -> work.apply(c))
                : manager.execute(work)).toCompletableFuture();
        assertTrue(result.cancel(false));
        acquired.complete(connection);
        released.complete(null);
        assertEquals(List.of("release"), events);
        assertTrue(result.isCancelled());
    }

    @Test
    void cancellationStopsFurtherStatementsAndWaitsForTheCurrentOne() {
        acquired.complete(connection);
        var result = manager.executeCancellable(null, (c, cancelled) -> {
            events.add("first");
            return inFlight.thenRun(() -> {
                if (!cancelled.getAsBoolean()) {
                    events.add("second");
                }
            });
        }).toCompletableFuture();

        assertTrue(result.cancel(false));
        assertFalse(inFlight.isDone());
        assertEquals(List.of("first"), events);
        inFlight.complete(null);
        assertEquals(List.of("first", "release"), events);
        released.complete(null);
        assertTrue(result.isCancelled());
    }

    @Test
    void cancellingAnExplicitConnectionDoesNotCancelTheDriversFuture() {
        var result = manager.execute(connection, c -> inFlight).toCompletableFuture();
        assertTrue(result.cancel(false));
        assertFalse(inFlight.isDone());
        inFlight.complete(null);
        assertTrue(events.isEmpty());
    }

    @Test
    void cancellingDuringReleaseDoesNotRepeatOrCancelRelease() {
        acquired.complete(connection);
        var result = manager.execute(c -> inFlight).toCompletableFuture();
        inFlight.complete(null);
        assertTrue(result.cancel(false));
        assertFalse(released.isDone());
        released.complete(null);
        assertEquals(List.of("release"), events);
        assertTrue(result.isCancelled());
    }
}
