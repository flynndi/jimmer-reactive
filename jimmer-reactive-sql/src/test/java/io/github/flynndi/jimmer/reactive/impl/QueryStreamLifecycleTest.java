package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

class QueryStreamLifecycleTest extends QueryStreamTestSupport {

    @Test
    void cancellationBeforeAnyRequestDoesNothing() throws Exception {
        publisher(8).subscribe(sink);
        sink.cancel();
        sink.request(1);
        assertTrue(events.isEmpty());
        assertEquals(0, sink.terminals());
    }

    @Test
    void cancellationWhileQueuedReleasesTheLateConnectionWithoutSql() throws Exception {
        var pending = new CompletableFuture<Driver>();
        acquisition = pending;
        publisher(8).subscribe(sink);
        sink.request(1);
        sink.cancel();
        assertEquals(List.of("acquire"), events);
        pending.complete(driver);
        assertNull(driver.sql);
        released.complete(null);
        assertEquals(List.of("acquire", "release"), events);
        assertEquals(0, sink.terminals());
    }

    @Test
    void cancelledBeforeDriverSubscriptionNeverRequestsSql() throws Exception {
        driver.delayed = true;
        publisher(8).subscribe(sink);
        sink.request(2);
        sink.cancel();
        driver.rows.onSubscribe(driver);
        assertEquals(1, driver.cancellations);
        assertTrue(driver.requests.isEmpty());
        assertEquals(List.of("acquire"), events);
        driver.closed.complete(null);
        released.complete(null);
        assertEquals(List.of("acquire", "release"), events);
        assertEquals(0, sink.terminals());
    }

    @Test
    void inFlightCancellationDropsLateRowsAndStillWaitsForClose() throws Exception {
        var read = new CompletableFuture<Long>();
        driver.read = n -> read.thenAccept(driver::emit);
        publisher(8).subscribe(sink);
        sink.request(4);
        sink.cancel();
        read.complete(1L);
        driver.rows.onComplete();
        assertEquals(List.of("acquire"), events);
        driver.closed.complete(null);
        assertEquals(List.of("acquire", "release"), events);
        released.complete(null);
        assertEquals(List.of(), sink.awaitItems(0, Duration.ZERO));
        assertEquals(0, sink.terminals());
    }

    @Test
    void ownerClosingTheDriverWithoutEofDoesNotCompleteAPartialResult() throws Exception {
        publisher(8).subscribe(sink);
        sink.request(2);
        driver.emit(1);
        driver.cancel();
        driver.closed.complete(null);
        released.complete(null);
        assertEquals(List.of("acquire", "release"), events);
        assertEquals(0, sink.terminals());
    }

    @Test
    void eofWaitsForBothCloseAndRelease() throws Exception {
        publisher(8).subscribe(sink);
        sink.request(2);
        driver.emit(1);
        driver.rows.onComplete();
        assertEquals(List.of(1L), sink.awaitItems(1, Duration.ZERO));
        assertEquals(List.of("acquire"), events);
        driver.closed.complete(null);
        assertEquals(List.of("acquire", "release"), events);
        assertEquals(0, sink.terminals());
        released.complete(null);
        assertEquals(List.of("subscribe", "request 2", "next", "complete"), sink.events());
    }

    @Test
    void mappingFailureRetainsBothCleanupErrors() throws Exception {
        var close = new IllegalStateException("close");
        var release = new IllegalStateException("release");
        publisher(8).subscribe(sink);
        sink.request(2);
        driver.emit(1);
        driver.emit("invalid long");
        assertEquals(1, driver.cancellations);
        driver.closed.completeExceptionally(close);
        assertEquals(0, sink.terminals());
        released.completeExceptionally(release);
        assertEquals(1, sink.terminals());
        assertArrayEquals(new Throwable[] { close, release }, sink.failure().getSuppressed());
        assertEquals(List.of(1L), sink.awaitItems(1, Duration.ZERO));
    }

    @Test
    void synchronousFailureInSecondRequestStillDrainsDriverCleanup() throws Exception {
        var failure = new IllegalStateException("second read");
        publisher(1).subscribe(sink);
        sink.request(1);
        driver.emit(1);
        driver.read = n -> {
            throw failure;
        };
        sink.request(1);
        assertEquals(1, driver.cancellations);
        assertEquals(0, sink.terminals());
        driver.closed.complete(null);
        released.complete(null);
        assertSame(failure, sink.failure());
        assertEquals(List.of(1L), sink.awaitItems(1, Duration.ZERO));
    }
}
