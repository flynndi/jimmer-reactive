package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

class QueryStreamDemandTest extends QueryStreamTestSupport {

    @Test
    void usesTheConfiguredBatchSizeWithoutChangingTheSqlLimit() throws Exception {
        var query = query(builder().setDefaultBatchSize(5).build(), 12);
        assertThrows(IllegalArgumentException.class, () -> query.stream(-1));
        query.stream().subscribe(sink);
        assertTrue(events.isEmpty());
        sink.request(Long.MAX_VALUE);
        assertEquals(5, driver.batchSize);
        assertEquals(List.of(5L), driver.requests);
        assertEquals(List.of(7L, 12), driver.variables);
        sink.cancel();
        driver.closed.complete(null);
        released.complete(null);
    }

    @Test
    void replenishesOnlyAfterOutstandingRowsAndSaturatesAtUnboundedDemand() throws Exception {
        publisher(3).subscribe(sink);
        sink.request(2);
        sink.request(4);
        assertEquals(3, driver.batchSize);
        assertEquals(List.of(2L), driver.requests);
        driver.emit(1);
        assertEquals(List.of(2L), driver.requests);
        driver.emit(2);
        assertEquals(List.of(2L, 3L), driver.requests);
        driver.emit(3);
        driver.emit(4);
        driver.emit(5);
        assertEquals(List.of(2L, 3L, 1L), driver.requests);
        sink.request(Long.MAX_VALUE - 1);
        sink.request(3);
        driver.emit(6);
        assertEquals(List.of(2L, 3L, 1L, 3L), driver.requests);
        sink.cancel();
        sink.cancel();
        driver.emit(7);
        driver.closed.complete(null);
        released.complete(null);
        assertEquals(1, driver.cancellations);
        assertEquals(6, sink.awaitItems(6, Duration.ZERO).size());
        assertEquals(0, sink.terminals());
    }

    @Test
    void concurrentRequestsNeverOverlapDriverCalls() throws Exception {
        var entered = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        driver.read = n -> {
            entered.complete(null);
            resume.orTimeout(5, TimeUnit.SECONDS).join();
        };
        publisher(8).subscribe(sink);
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> {
                sink.request(1);
                return null;
            });
            entered.get(5, TimeUnit.SECONDS);
            try {
                sink.request(4);
                driver.emit(1);
                assertEquals(List.of(1L), driver.requests);
            } finally {
                resume.complete(null);
            }
            first.get(5, TimeUnit.SECONDS);
        }
        assertEquals(List.of(1L, 4L), driver.requests);
        sink.cancel();
        driver.closed.complete(null);
        released.complete(null);
        assertEquals(1, driver.cancellations);
    }

    @Test
    void synchronousPerRowRequestsDoNotGrowTheStack() {
        released.complete(null);
        driver.read = n -> {
            assertEquals(1, n);
            driver.emit(driver.requests.size());
            if (driver.requests.size() == 10_000) {
                driver.rows.onComplete();
                driver.closed.complete(null);
            }
        };
        int[] received = { 0 };
        publisher(3).subscribe(new Flow.Subscriber<>() {
            private Flow.Subscription subscription;

            public void onSubscribe(Flow.Subscription subscription) {
                this.subscription = subscription;
                subscription.request(1);
            }

            public void onNext(Long id) {
                assertEquals(++received[0], id);
                subscription.request(1);
            }

            public void onError(Throwable error) {
                events.add("error " + error);
            }

            public void onComplete() {
                events.add("complete");
            }
        });
        assertEquals(10_000, received[0]);
        assertEquals(List.of("acquire", "release", "complete"), events);
    }

    @Test
    void invalidInitialDemandFailsOnlyOnceWithoutBorrowing() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> publisher(0));
        publisher(8).subscribe(sink);
        sink.request(0);
        sink.request(-1);
        sink.request(1);
        assertInstanceOf(IllegalArgumentException.class, sink.failure());
        assertEquals(1, sink.terminals());
        assertTrue(events.isEmpty());
    }

    @Test
    void invalidDemandDuringReadCancelsUpstreamBeforeSignallingFailure() throws Exception {
        publisher(8).subscribe(sink);
        sink.request(1);
        sink.request(-1);
        sink.request(0);
        assertEquals(1, driver.cancellations);
        driver.closed.complete(null);
        assertEquals(0, sink.terminals());
        released.complete(null);
        assertEquals(1, sink.terminals());
        assertInstanceOf(IllegalArgumentException.class, sink.failure());
    }
}
