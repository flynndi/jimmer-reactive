package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationQueries;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static java.util.concurrent.CompletableFuture.completedFuture;

record AssociationLoader(
        AssociationFetch fetch,
        AssociationQueries queries,
        Function<QueryPlan<?>, CompletionStage<List<?>>> select
) {
    CompletionStage<List<?>> load(List<?> rows) {
        return load(rows, fetch.depth());
    }

    private CompletionStage<List<?>> load(List<?> rows, int remaining) {
        var index = new AssociationIndex(fetch.target(), rows);
        var keys = index.keys();
        if (keys.isEmpty()) {
            return completedFuture(rows);
        }
        if (fetch.field().getProp().isColumnDefinition()) {
            var byId = new HashMap<Object, Object>();
            return batches(keys, (batch, targets) -> addParents(byId, targets))
                    .thenApply(ignored -> index.attach(byId::get));
        }
        var children = new HashMap<Object, List<Object>>();
        return batches(keys, (batch, targets) -> {
            for (Object row : targets) {
                Object parentId = batch.size() == 1 ? batch.getFirst() : ((Tuple2<?, ?>) row).get_1();
                Object child = batch.size() == 1 ? row : ((Tuple2<?, ?>) row).get_2();
                children.computeIfAbsent(parentId, k -> new ArrayList<>()).add(child);
            }
        }).thenCompose(ignored -> {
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

    private CompletionStage<Void> batches(List<Object> keys, BiConsumer<List<Object>, List<?>> merge) {
        CompletionStage<Void> done = completedFuture(null);
        for (int start = 0; start < keys.size(); ) {
            int end = start + Math.min(fetch.batchSize(), keys.size() - start);
            var batch = keys.subList(start, end);
            done = done.thenCompose(ignored -> select.apply(queries.prepare(batch))
                    .thenAccept(targets -> merge.accept(batch, targets)));
            start = end;
        }
        return done;
    }

    private static void addParents(Map<Object, Object> byId, List<?> targets) {
        for (Object target : targets) {
            byId.put(Ids.idOf((ImmutableSpi) target), target);
        }
    }
}
