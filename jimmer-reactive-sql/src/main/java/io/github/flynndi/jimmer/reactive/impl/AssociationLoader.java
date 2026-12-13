package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;
import org.jspecify.annotations.Nullable;

record AssociationLoader(
        AssociationFetch fetch,
        @Nullable ReactiveCacheLoader cache,
        BiFunction<List<Object>, Boolean, CompletionStage<List<?>>> select) {
    CompletionStage<List<?>> load(List<?> rows) {
        return load(rows, fetch.depth());
    }

    private CompletionStage<List<?>> load(List<?> rows, int remaining) {
        var index = new AssociationIndex(fetch.target(), rows, cache != null);
        var keys = index.keys();
        if (keys.isEmpty()) {
            return completedFuture(rows);
        }
        boolean reference = fetch.field().getProp().isColumnDefinition();
        if (reference && cache == null) {
            var byId = new HashMap<Object, Object>();
            return loadTargets(keys, byId).thenApply(ignored -> index.attach(byId::get));
        }
        var children = new HashMap<Object, List<Object>>();
        var loaded = cache == null ? loadByOwner(keys, children) : loadCached(keys, children, reference);
        return loaded.thenCompose(ignored -> {
            if (reference) {
                return completedFuture(index.attach(key -> children.containsKey(key) ? children.get(key).getFirst() : null));
            }
            if (remaining == 1 || children.isEmpty()) {
                return completedFuture(index.attach(key -> children.getOrDefault(key, List.of())));
            }
            // Walk the next level in parent order, retaining each sibling list's SQL order.
            var next = new ArrayList<>();
            for (var key : keys) {
                next.addAll(children.getOrDefault(key, List.of()));
            }
            return load(next, remaining - 1).thenApply(resolved -> {
                var iterator = resolved.iterator();
                for (var key : keys) {
                    var siblings = children.get(key);
                    if (siblings != null) {
                        siblings.replaceAll(child -> iterator.next());
                    }
                }
                return index.attach(key -> children.getOrDefault(key, List.of()));
            });
        });
    }

    private CompletionStage<Void> loadCached(
            List<Object> keys, Map<Object, List<Object>> children, boolean reference) {
        var targets = new HashMap<Object, Object>();
        // Read pairs after the cache snapshot. Even an FK from the root SQL can predate an invalidation.
        return cache.load(keys, missing -> loadByOwner(missing, children).thenApply(ignored -> {
            // Keep this read's projections, but share only ordered IDs, including empty lists.
            var ids = new LinkedHashMap<Object, Object>();
            for (var key : missing) {
                var rows = children.getOrDefault(key, List.of());
                addTargets(targets, rows);
                if (reference) {
                    ids.put(key, rows.isEmpty() ? null : Ids.idOf((ImmutableSpi) rows.getFirst()));
                } else {
                    ids.put(key, rows.stream().map(row -> Ids.idOf((ImmutableSpi) row)).toList());
                }
            }
            return ids;
        })).thenCompose(ids -> {
            var required = new LinkedHashSet<>();
            for (var value : ids.values())
                required.addAll(targetIds(value, reference));
            required.removeAll(targets.keySet());
            return loadTargets(List.copyOf(required), targets).thenRun(() -> {
                for (var key : keys) {
                    if (children.containsKey(key))
                        continue;
                    for (var id : targetIds(ids.get(key), reference)) {
                        var child = targets.get(id);
                        if (child != null)
                            children.computeIfAbsent(key, k -> new ArrayList<>()).add(child);
                    }
                }
            });
        });
    }

    private static List<?> targetIds(@Nullable Object value, boolean reference) {
        if (value == null)
            return List.of();
        return reference ? List.of(value) : (List<?>) value;
    }

    private CompletionStage<Void> loadByOwner(List<Object> keys, Map<Object, List<Object>> children) {
        return batches(keys, false, (batch, targets) -> {
            for (Object row : targets) {
                Object parentId = batch.size() == 1 ? batch.getFirst() : ((Tuple2<?, ?>) row).get_1();
                Object child = batch.size() == 1 ? row : ((Tuple2<?, ?>) row).get_2();
                children.computeIfAbsent(parentId, k -> new ArrayList<>()).add(child);
            }
        });
    }

    private CompletionStage<Void> loadTargets(List<Object> keys, Map<Object, Object> byId) {
        return batches(keys, true, (batch, targets) -> addTargets(byId, targets));
    }

    private CompletionStage<Void> batches(List<Object> keys, boolean byTargetId, BiConsumer<List<Object>, List<?>> merge) {
        CompletionStage<Void> done = completedFuture(null);
        for (int start = 0; start < keys.size();) {
            int end = start + Math.min(fetch.batchSize(), keys.size() - start);
            var batch = keys.subList(start, end);
            done = done.thenCompose(ignored -> select.apply(batch, byTargetId)
                    .thenAccept(targets -> merge.accept(batch, targets)));
            start = end;
        }
        return done;
    }

    private static void addTargets(Map<Object, Object> byId, List<?> targets) {
        for (Object target : targets) {
            byId.put(Ids.idOf((ImmutableSpi) target), target);
        }
    }
}
