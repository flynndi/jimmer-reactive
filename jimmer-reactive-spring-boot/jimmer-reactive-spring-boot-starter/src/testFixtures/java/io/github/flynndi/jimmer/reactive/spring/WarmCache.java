package io.github.flynndi.jimmer.reactive.spring;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeDraft;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;

public final class WarmCache implements ReactiveCacheFactory, ReactiveCache<Long, TreeNode> {
    public int reads;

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
