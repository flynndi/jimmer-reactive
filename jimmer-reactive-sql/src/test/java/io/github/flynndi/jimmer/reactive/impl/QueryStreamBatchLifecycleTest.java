package io.github.flynndi.jimmer.reactive.impl;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.model.provider.ResolverNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeFetcher;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

class QueryStreamBatchLifecycleTest extends QueryStreamTestSupport {

    private final ManualSubscriber<ResolverNode> nodes = new ManualSubscriber<>();
    private final CompletableFuture<Map<Long, List<Long>>> gate = new CompletableFuture<>();

    private void start() throws Exception {
        var client = builder(ResolverNode.class)
                .setTransientResolverProvider(new ReactiveTransientResolverProvider() {
                    @Override
                    public ReactiveTransientResolver<?, ?> get(String ref, ReactiveJSqlClient sqlClient) {
                        return (ReactiveTransientResolver<Long, List<Long>>) (ids, bound) -> {
                            events.add("resolve " + ids);
                            return gate;
                        };
                    }
                }).build();
        var node = ResolverNodeTable.$;
        client.createQuery(node).select(node.fetch(ResolverNodeFetcher.$.related())).stream(2).subscribe(nodes);
        nodes.request(Long.MAX_VALUE);
        driver.emit(1L);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void driverCloseMustWaitForTheFinalBatch(boolean full) throws Exception {
        start();
        if (full)
            driver.emit(2L);
        driver.rows.onComplete();
        driver.closed.complete(null);
        assertEquals(List.of("acquire", full ? "resolve [1, 2]" : "resolve [1]"), events);
        assertEquals(0, nodes.itemCount());
        gate.complete(Map.of());
        assertEquals("release", events.getLast());
        assertEquals(full ? 2 : 1, nodes.itemCount());
        assertEquals(0, nodes.terminals());
        released.complete(null);
        assertEquals(1, nodes.terminals());
        assertNull(nodes.failure());
        assertEquals(List.of(2L), driver.requests);
    }

    @Test
    void cannotReadAheadWhileATransientFieldIsPending() throws Exception {
        start();
        driver.emit(2L);
        nodes.request(10);
        assertEquals(List.of(2L), driver.requests);
        assertEquals(0, nodes.itemCount());
        gate.complete(Map.of());
        assertEquals(List.of(2L, 2L), driver.requests);
        driver.emit(3L);
        nodes.cancel();
        driver.closed.complete(null);
        released.complete(null);
        assertEquals(List.of("acquire", "resolve [1, 2]", "release"), events);
        assertEquals(List.of(1L, 2L), nodes.awaitItems(2, Duration.ZERO).stream().map(ResolverNode::id).toList());
        assertEquals(0, nodes.terminals());
    }

    @Test
    void cancelAfterEofWaitsForTheResolverAndSuppressesDelivery() throws Exception {
        start();
        driver.rows.onComplete();
        driver.closed.complete(null);
        nodes.cancel();
        assertEquals(List.of("acquire", "resolve [1]"), events);
        gate.complete(Map.of());
        released.complete(null);
        assertEquals(List.of("acquire", "resolve [1]", "release"), events);
        assertEquals(0, nodes.itemCount());
        assertEquals(0, nodes.terminals());
    }

    @Test
    void transactionOwnerClosesWithoutEofDuringResolution() throws Exception {
        start();
        driver.emit(2L);
        driver.closed.complete(null);
        assertEquals(List.of("acquire", "resolve [1, 2]"), events);
        gate.complete(Map.of());
        released.complete(null);
        assertEquals(List.of("acquire", "resolve [1, 2]", "release"), events);
        assertEquals(0, nodes.itemCount());
        assertEquals(0, nodes.terminals());
        assertEquals(List.of(2L), driver.requests);
    }

    @Test
    void excessDriverRowCannotReleaseAnUnfinishedBatch() throws Exception {
        start();
        driver.emit(2L);
        driver.emit(3L);
        assertEquals(0, driver.cancellations);
        gate.complete(Map.of());
        assertEquals(1, driver.cancellations);
        driver.closed.complete(null);
        released.complete(null);
        assertInstanceOf(IllegalStateException.class, nodes.failure());
        assertTrue(nodes.failure().getMessage().contains("without demand"));
        assertEquals(0, nodes.itemCount());
    }

    @Test
    void finalResolverFailureSurvivesDriverAndReleaseErrors() throws Exception {
        start();
        driver.rows.onComplete();
        var failure = new IllegalStateException("resolver");
        var cleanup = new IllegalArgumentException("cursor");
        var release = new IllegalArgumentException("release");
        driver.closed.completeExceptionally(cleanup);
        gate.completeExceptionally(failure);
        released.completeExceptionally(release);
        assertSame(failure, nodes.failure());
        assertArrayEquals(new Throwable[] { cleanup, release }, failure.getSuppressed());
        assertEquals(1, nodes.terminals());
        assertEquals(0, nodes.itemCount());
    }
}
