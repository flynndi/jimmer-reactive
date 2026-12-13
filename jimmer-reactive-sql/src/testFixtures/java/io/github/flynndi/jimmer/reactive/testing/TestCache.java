package io.github.flynndi.jimmer.reactive.testing;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;

import java.util.*;
import java.util.concurrent.CompletionStage;

import static java.util.concurrent.CompletableFuture.completedFuture;

public class TestCache implements ReactiveCache<Object, Object> {

    public final List<List<Object>> requests = new ArrayList<>();
    private final Map<Scope, Map<Object, Object>> data = new HashMap<>();
    private long version;
    public int reads;
    public int writes;

    @Override
    public synchronized CompletionStage<Snapshot<Object, Object>> getAll(Scope scope, Collection<Object> keys) {
        reads++;
        requests.add(List.copyOf(keys));
        var entries = data.getOrDefault(scope, Map.of());
        var hits = new HashMap<Object, Object>();
        for (Object key : keys) {
            if (entries.containsKey(key)) {
                hits.put(key, entries.get(key));
            }
        }
        return completedFuture(new Snapshot<>(hits, version));
    }

    @Override
    public synchronized CompletionStage<Boolean> putAllIfUnchanged(
            Scope scope, Map<Object, Object> values, Object expected
    ) {
        if (!expected.equals(version)) {
            return completedFuture(false);
        }
        writes++;
        data.computeIfAbsent(scope, ignored -> new HashMap<>()).putAll(values);
        return completedFuture(true);
    }

    @Override
    public synchronized CompletionStage<Void> deleteAll(String dataSource, Collection<Object> keys, Object reason) {
        version++;
        data.forEach((scope, entries) -> {
            if (scope.dataSource().equals(dataSource)) {
                keys.forEach(entries::remove);
            }
        });
        return completedFuture(null);
    }

    @Override
    public synchronized CompletionStage<Void> invalidateAll(String dataSource) {
        version++;
        data.keySet().removeIf(scope -> scope.dataSource().equals(dataSource));
        return completedFuture(null);
    }
}
