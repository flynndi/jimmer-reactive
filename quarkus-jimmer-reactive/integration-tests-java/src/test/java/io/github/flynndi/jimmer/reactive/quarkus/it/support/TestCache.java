package io.github.flynndi.jimmer.reactive.quarkus.it.support;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableType;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.AuditedEntry;

/** One in-memory backend shared by the clients in a test. */
public final class TestCache implements ReactiveCache<Object, Object> {
    final Map<Scope, Map<Object, Object>> data = new HashMap<>();
    public int reads;
    public int writes;
    public int clears;
    public boolean failNextEviction;
    private long version;

    public static ReactiveCacheFactory entries() {
        return new ReactiveCacheFactory() {
            @Override
            public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
                return type.getJavaClass() == AuditedEntry.class ? new TestCache() : null;
            }
        };
    }

    @Override
    public synchronized CompletionStage<Snapshot<Object, Object>> getAll(Scope scope, Collection<Object> keys) {
        reads++;
        var rows = data.getOrDefault(scope, Map.of());
        var hits = new HashMap<>();
        for (var key : keys) {
            if (rows.containsKey(key))
                hits.put(key, rows.get(key));
        }
        return completedFuture(new Snapshot<>(hits, version));
    }

    @Override
    public synchronized CompletionStage<Boolean> putAllIfUnchanged(Scope scope, Map<Object, Object> values, Object expected) {
        if (!expected.equals(version))
            return completedFuture(false);
        data.computeIfAbsent(scope, ignored -> new HashMap<>()).putAll(values);
        writes++;
        return completedFuture(true);
    }

    @Override
    public CompletionStage<Void> deleteAll(String dataSource, Collection<Object> keys, Object reason) {
        return evict(dataSource, keys);
    }

    @Override
    public CompletionStage<Void> invalidateAll(String dataSource) {
        return evict(dataSource, null);
    }

    private synchronized CompletionStage<Void> evict(String dataSource, Collection<Object> keys) {
        if (failNextEviction) {
            failNextEviction = false;
            return failedFuture(new IllegalStateException("Cache unavailable"));
        }
        version++;
        clears++;
        data.forEach((scope, rows) -> {
            if (dataSource.equals(scope.dataSource())) {
                if (keys == null)
                    rows.clear();
                else
                    rows.keySet().removeAll(keys);
            }
        });
        return completedFuture(null);
    }
}
