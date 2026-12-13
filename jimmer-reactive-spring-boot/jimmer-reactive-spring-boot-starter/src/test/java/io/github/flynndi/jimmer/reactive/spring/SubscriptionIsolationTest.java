package io.github.flynndi.jimmer.reactive.spring;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.*;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

class SubscriptionIsolationTest {

    private record Tenant(String name) implements Filter<TreeNodeProps> {
        @Override
        public void filter(FilterArgs<TreeNodeProps> args) {
            args.where(args.getTable().name().eq(name));
        }
    }

    @Test
    void interleavedSubscriptionsKeepRootAndChildFiltersOnTheirOwnConnection() {
        var a = new Tenant("a");
        var b = new Tenant("b");
        var first = new RecordingConnection();
        var second = new RecordingConnection();
        var pool = new RecordingConnection();
        var client = ReactorJSqlClient.create(new JimmerReactiveAutoConfigurationTest.Factory(),
                pool.builder(TreeNode.class).addDisabledFilters(a, b).build());
        var table = TreeNodeTable.$;
        var fields = TreeNodeFetcher.$.name().childNodes(TreeNodeFetcher.$.name());
        Mono<TreeNode> query = Mono.deferContextual(ctx -> {
            Tenant tenant = ctx.get(Tenant.class);
            var filtered = client.filters(config -> config.enable(tenant));
            return filtered.withConnection(ctx.get(ReactiveConnection.class),
                    bound -> bound.createQuery(table).select(table.fetch(fields)).fetchOne());
        });

        var rootA = first.pending();
        var rootB = second.pending();
        first.reply(2L, "a");
        second.reply(2L, "b");
        StepVerifier.create(Mono.zip(
                query.contextWrite(Context.of(Tenant.class, a, ReactiveConnection.class, first)),
                query.contextWrite(Context.of(Tenant.class, b, ReactiveConnection.class, second)))).then(() -> {
                    // fetchOne limits the root to two rows to check uniqueness.
                    assertEquals(List.of(List.of("a", 2)), first.bindings);
                    assertEquals(List.of(List.of("b", 2)), second.bindings);
                    rootB.complete(new ReactiveResultSet(List.of(i -> i == 0 ? 1L : "b")));
                    rootA.complete(new ReactiveResultSet(List.of(i -> i == 0 ? 1L : "a")));
                }).assertNext(pair -> {
                    assertEquals("a", pair.getT1().childNodes().getFirst().name());
                    assertEquals("b", pair.getT2().childNodes().getFirst().name());
                }).expectComplete().verify(Duration.ofSeconds(5));
        assertEquals(List.of(1L, "a"), first.bindings.getLast());
        assertEquals(List.of(1L, "b"), second.bindings.getLast());
        assertEquals(0, pool.borrows);
    }

    @Test
    void onlyAnOrdinaryReadCanUseTheSharedObjectCache() {
        var pool = new RecordingConnection();
        var cache = new WarmCache();
        var client = pool.builder(TreeNode.class).setCacheFactory(cache).build();
        var fields = TreeNodeFetcher.$.name();
        var read = Mono.fromCompletionStage(() -> client.findById(fields, 1L)).map(TreeNode::name);
        StepVerifier.create(read).expectNext("cached").verifyComplete();
        assertTrue(pool.statements.isEmpty());

        pool.transaction = true;
        pool.reply(1L, "in transaction");
        StepVerifier.create(read).expectNext("in transaction").verifyComplete();
        var existing = new RecordingConnection();
        existing.reply(1L, "explicit");
        var explicit = Mono.fromCompletionStage(() -> client.withConnection(existing, bound -> bound.findById(fields, 1L)));
        StepVerifier.create(explicit.map(TreeNode::name))
                .expectNext("explicit").verifyComplete();
        assertEquals(1, cache.reads);
        assertEquals(2, pool.releases);
        assertEquals(0, existing.releases);
    }

    static final class WarmCache implements ReactiveCacheFactory, ReactiveCache<Long, TreeNode> {
        int reads;

        @Override
        public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
            return this;
        }

        @Override
        public CompletionStage<Snapshot<Long, TreeNode>> getAll(Scope scope, Collection<Long> keys) {
            reads++;
            var node = TreeNodeDraft.$.produce(d -> d.setId(1L).setName("cached"));
            return completedFuture(new Snapshot<>(Map.of(1L, node), 0));
        }

        @Override
        public CompletionStage<Boolean> putAllIfUnchanged(Scope scope, Map<Long, TreeNode> values, Object version) {
            throw new AssertionError("Unexpected cache write");
        }

        @Override
        public CompletionStage<Void> deleteAll(String source, Collection<Long> keys, Object reason) {
            throw new AssertionError("Unexpected eviction");
        }

        @Override
        public CompletionStage<Void> invalidateAll(String source) {
            throw new AssertionError("Unexpected invalidation");
        }
    }
}
