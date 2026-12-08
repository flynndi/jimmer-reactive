package io.github.flynndi.jimmer.reactive;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class BorrowedConnectionTest {

    @Test
    void waitsForAcquisitionWorkAndReleaseInOrder() {
        var events = new ArrayList<String>();
        var connection = new ReactiveConnection() {};
        var acquired = new CompletableFuture<ReactiveConnection>();
        var work = new CompletableFuture<String>();
        var released = new CompletableFuture<Void>();
        var manager = ReactiveConnectionManager.of(
                () -> {
                    events.add("acquire");
                    return acquired;
                },
                borrowed -> {
                    assertSame(connection, borrowed);
                    events.add("release");
                    return released;
                }
        );

        var result = manager.execute(null, borrowed -> {
            assertSame(connection, borrowed);
            events.add("work");
            return work;
        }).toCompletableFuture();

        assertEquals(List.of("acquire"), events);
        assertFalse(result.isDone());

        acquired.complete(connection);
        assertEquals(List.of("acquire", "work"), events);
        assertFalse(result.isDone());

        work.complete("done");
        assertEquals(List.of("acquire", "work", "release"), events);
        assertFalse(result.isDone());

        released.complete(null);
        assertEquals("done", result.resultNow());
        assertEquals(List.of("acquire", "work", "release"), events);
    }

    @Test
    void overlappingOperationsReleaseTheirOwnConnections() {
        var released = new ArrayList<ReactiveConnection>();
        var manager = ReactiveConnectionManager.of(
                () -> CompletableFuture.completedFuture(new ReactiveConnection() {}),
                connection -> {
                    released.add(connection);
                    return CompletableFuture.completedFuture(null);
                }
        );
        var gate = new CompletableFuture<Void>();
        var first = manager.execute(connection -> gate.thenApply(ignored -> connection));
        var second = manager.execute(CompletableFuture::completedFuture).toCompletableFuture().resultNow();
        assertEquals(List.of(second), released);

        gate.complete(null);
        var firstConnection = first.toCompletableFuture().resultNow();
        assertNotSame(firstConnection, second);
        assertEquals(List.of(second, firstConnection), released);
    }
}
