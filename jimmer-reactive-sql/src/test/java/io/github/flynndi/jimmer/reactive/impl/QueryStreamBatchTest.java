package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.babyfish.jimmer.sql.model.provider.ResolverNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeFetcher;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;

class QueryStreamBatchTest extends QueryStreamTestSupport implements ReactiveExecutor {

    private static final ResolverNodeFetcher RELATED = ResolverNodeFetcher.$.related();
    private final ManualSubscriber<ResolverNode> nodes = new ManualSubscriber<>();
    private final List<List<Object>> lookups = new ArrayList<>();

    private void subscribe(ReactiveTransientResolver<Long, List<Long>> resolver) {
        var client = builder(ResolverNode.class).setExecutor(this)
                .setTransientResolverProvider(new ReactiveTransientResolverProvider() {
                    @Override
                    public ReactiveTransientResolver<?, ?> get(String ref, ReactiveJSqlClient sqlClient) {
                        return resolver;
                    }
                }).build();
        var node = ResolverNodeTable.$;
        client.createQuery(node).select(node.fetch(RELATED)).stream(3).subscribe(nodes);
    }

    @Test
    void deduplicatesOwnersPerBatchAndConvertsDefaultAndExplicitTargetIds() throws Exception {
        var calls = new ArrayList<List<Long>>();
        subscribe(new ReactiveTransientResolver<>() {
            @Override
            public CompletionStage<Map<Long, List<Long>>> resolve(Collection<Long> ids, ReactiveJSqlClient bound) {
                calls.add(List.copyOf(ids));
                return completedFuture(Map.of(1L, List.of(9L, 7L, 9L)));
            }

            @Override
            public List<Long> getDefaultValue() {
                return List.of(5L);
            }
        });
        nodes.request(4);
        driver.emit(1L);
        driver.emit(2L);
        assertTrue(calls.isEmpty());
        driver.emit(1L);
        driver.emit(2L);
        driver.rows.onComplete();
        driver.closed.complete(null);
        released.complete(null);
        assertNull(nodes.failure());
        assertEquals(1, nodes.terminals());
        assertEquals(List.of(3L, 1L), driver.requests);
        assertEquals(List.of(List.of(1L, 2L), List.of(2L)), calls);
        var ids = nodes.awaitItems(4, Duration.ZERO).stream()
                .map(owner -> owner.related().stream().map(ResolverNode::id).toList()).toList();
        assertEquals(List.of(List.of(9L, 7L, 9L), List.of(5L), List.of(9L, 7L, 9L), List.of(5L)), ids);
        assertTrue(lookups.isEmpty());
    }

    @Test
    void overlappingResolverIdsFailWithoutAnotherLeaseOrBatch() throws Exception {
        subscribe((ids, bound) -> bound.findByIds(RELATED, ids).thenApply(ignored -> Map.of()));
        nodes.request(1);
        driver.emit(1L);
        assertEquals(1, driver.cancellations);
        assertEquals(List.of(List.of(1L)), lookups);
        driver.closed.complete(null);
        assertEquals(0, nodes.terminals());
        released.complete(null);
        assertEquals(List.of("acquire", "release"), events);
        assertInstanceOf(IllegalStateException.class, nodes.failure());
        assertTrue(nodes.failure().getMessage().contains("overlapping IDs"));
        assertEquals(0, nodes.itemCount());
    }

    private enum Stop {
        CANCEL,
        INVALID_DEMAND,
        DRIVER_ERROR,
        DRIVER_CLOSE_FAILURE
    }

    @ParameterizedTest
    @EnumSource(Stop.class)
    void stoppedResolverCannotIssueItsDeferredQuery(Stop reason) throws Exception {
        var gate = new CompletableFuture<Void>();
        subscribe((ids, bound) -> gate.thenCompose(ignored -> bound.findByIds(ResolverNodeFetcher.$, ids))
                .thenApply(ignored -> Map.of()));
        nodes.request(1);
        driver.emit(1L);
        var failure = new IllegalStateException("driver failure");
        switch (reason) {
            case CANCEL -> nodes.cancel();
            case INVALID_DEMAND -> nodes.request(0);
            case DRIVER_ERROR -> driver.rows.onError(failure);
            case DRIVER_CLOSE_FAILURE -> driver.closed.completeExceptionally(failure);
        }
        assertEquals(List.of("acquire"), events);
        gate.complete(null);
        assertTrue(lookups.isEmpty());
        driver.closed.complete(null);
        released.complete(null);
        assertEquals(List.of("acquire", "release"), events);
        assertEquals(reason == Stop.CANCEL ? 0 : 1, nodes.terminals());
        switch (reason) {
            case CANCEL -> assertEquals(1, driver.cancellations);
            case INVALID_DEMAND -> assertInstanceOf(IllegalArgumentException.class, nodes.failure());
            default -> assertSame(failure, nodes.failure());
        }
        assertEquals(0, nodes.itemCount());
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(ReactiveConnection db, String sql, List<Object> args) {
        assertSame(driver, db);
        lookups.add(args);
        return completedFuture(new ReactiveResultSet(args.stream()
                .map(id -> (ReactiveResultSet.Row) index -> id).toList()));
    }

    @Override
    public CompletionStage<Void> stream(ReactiveConnection db, String sql, List<Object> args, int batchSize,
            Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
        return db.stream(sql, args, batchSize, subscriber);
    }
}
