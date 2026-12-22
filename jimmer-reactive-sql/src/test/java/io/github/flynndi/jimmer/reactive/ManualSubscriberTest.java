package io.github.flynndi.jimmer.reactive;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.SubmissionPublisher;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

class ManualSubscriberTest {

    @Test
    void requestsOnlyTheNextBatchAndRecordsCancellation() throws Exception {
        var sink = new ManualSubscriber<Integer>();
        try (var source = new SubmissionPublisher<Integer>(Runnable::run, 8)) {
            source.subscribe(sink);
            for (int i = 1; i <= 4; i++)
                source.submit(i);
            assertEquals(List.of(), sink.awaitItems(0, Duration.ZERO));
            sink.request(2);
            assertEquals(List.of(1, 2), sink.awaitItems(2, Duration.ZERO));
            sink.request(1);
            sink.cancel();
        }
        assertEquals(List.of(1, 2, 3), sink.awaitItems(3, Duration.ZERO));
        assertEquals(3, sink.requested());
        assertEquals(0, sink.terminals());
        assertEquals(List.of("subscribe", "request 2", "next", "next", "request 1", "next", "cancel"), sink.events());
    }

    @Test
    void reportsDemandAndSignalsWhenAnItemNeverArrives() throws Exception {
        var sink = new ManualSubscriber<Long>();
        try (var source = new SubmissionPublisher<Long>(Runnable::run, 1)) {
            source.subscribe(sink);
            sink.request(2);
            source.submit(1L);
            var error = assertThrows(AssertionError.class, () -> sink.awaitItems(2, Duration.ZERO));
            assertTrue(error.getMessage().contains("requested=2, items=[1], events=[subscribe, request 2, next]"));
        }
        assertEquals(1, sink.terminals());
    }
}
