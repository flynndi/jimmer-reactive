package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

class QueryStreamConnectionTest extends QueryStreamTestSupport {

    @Test
    void eachSubscriptionReadsFromItsOwnReplicaConnection() throws Exception {
        var replicas = new ArrayList<Driver>();
        var replica = ReactiveConnectionManager.of(() -> {
            var connection = new Driver();
            replicas.add(connection);
            return completedFuture(connection);
        }, ignored -> completedFuture(null));
        var rows = query(builder().setSlaveConnectionManager(replica).build(), 10).stream(4);
        var other = new ManualSubscriber<Long>();
        rows.subscribe(sink);
        rows.subscribe(other);
        assertTrue(replicas.isEmpty());
        sink.request(1);
        other.request(9);
        sink.cancel();
        replicas.getFirst().closed.complete(null);
        assertEquals(List.of(1L), replicas.getFirst().requests);
        assertEquals(List.of(4L), replicas.getLast().requests);
        assertEquals(0, replicas.getLast().cancellations);
        replicas.getLast().rows.onComplete();
        replicas.getLast().closed.complete(null);
        assertEquals(1, other.terminals());
        assertEquals(0, sink.terminals());
        assertTrue(events.isEmpty());
    }

    @Test
    void bindingOutlivesCancellationUntilDriverCleanupAndNeverReleasesTheCallersConnection() throws Exception {
        var scope = new CompletableFuture<Void>();
        var result = builder().setSlaveConnectionManager(manager).build().withConnection(driver, bound -> {
            query(bound, 5).stream(8).subscribe(sink);
            return scope;
        }).toCompletableFuture();
        sink.request(1);
        assertEquals(List.of(1L), driver.requests);
        sink.cancel();
        scope.complete(null);
        assertFalse(result.isDone());
        driver.closed.complete(null);
        assertNull(result.resultNow());
        assertEquals(0, sink.terminals());
        assertTrue(events.isEmpty());
    }

    @Test
    void cancellingTheConnectionCallbackAbortsAPausedDriver() throws Exception {
        var scope = new CompletableFuture<Void>();
        var outer = builder().build().withConnection(driver, bound -> {
            query(bound, 5).stream(8).subscribe(sink);
            return scope;
        });
        sink.request(1);
        driver.emit(1);
        outer.toCompletableFuture().cancel(false);
        assertEquals(1, driver.cancellations);
        driver.closed.complete(null);
        scope.complete(null);
        assertInstanceOf(CancellationException.class, sink.failure());
        assertTrue(events.isEmpty());
    }

    @Test
    void expiredBindingIsCheckedEvenForZeroLimit() throws Exception {
        var client = builder().build();
        var escaped = client.withConnection(driver, bound -> completedFuture(query(bound, 0).stream(8)))
                .toCompletableFuture().resultNow();
        escaped.subscribe(sink);
        sink.request(1);
        assertInstanceOf(IllegalStateException.class, sink.failure());
        var empty = new ManualSubscriber<Long>();
        query(client, 0).stream(8).subscribe(empty);
        empty.request(1);
        assertEquals(List.of("subscribe", "request 1", "complete"), empty.events());
        assertTrue(events.isEmpty());
    }

    @Test
    void missingTransactionRejectsTheStreamBeforeSql() throws Exception {
        driver.active = false;
        released.complete(null);
        publisher(8).subscribe(sink);
        sink.request(1);
        assertNull(driver.sql);
        assertInstanceOf(IllegalStateException.class, sink.failure());
        assertEquals(List.of("acquire", "release"), events);
    }
}
