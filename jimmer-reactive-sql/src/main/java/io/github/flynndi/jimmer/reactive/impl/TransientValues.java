package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherImpl;
import org.babyfish.jimmer.sql.fetcher.impl.FetcherImplementor;
import org.babyfish.jimmer.sql.fetcher.impl.Ids;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;

final class TransientValues {
    private TransientValues() {
    }

    /** Carry the resolution chain on the bound client across asynchronous callbacks. */
    record Path(Path parent, ReactiveTransientResolver<?, ?> resolver, Set<Object> ids) {
        Path {
            for (var ancestor = parent; ancestor != null; ancestor = ancestor.parent()) {
                if (resolver.equals(ancestor.resolver()) && !Collections.disjoint(ids, ancestor.ids())) {
                    throw new IllegalStateException("Recursive transient resolver on overlapping IDs: " + ids);
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    static CompletionStage<Map<Object, Object>> resolve(
            ReactiveTransientResolver<?, ?> resolver, List<Object> ids, ReactiveJSqlClient bound, BooleanSupplier cancelled) {
        var typed = (ReactiveTransientResolver<Object, Object>) resolver;
        return typed.resolve(ids, bound).thenApply(resolved -> {
            if (cancelled.getAsBoolean())
                throw new CancellationException();
            Object fallback = resolved.keySet().containsAll(ids) ? null : typed.getDefaultValue();
            var values = new LinkedHashMap<Object, Object>();
            for (Object id : ids) {
                var value = resolved.getOrDefault(id, fallback);
                values.put(id, value instanceof List<?> list ? list.stream().toList() : value);
            }
            return values;
        });
    }

    static CompletionStage<Map<Object, Object>> fetch(
            Field field, Map<Object, Object> values, ReactiveJSqlClient bound) {
        var prop = field.getProp();
        var targetIds = new LinkedHashSet<Object>();
        boolean list = prop.isReferenceList(TargetLevel.ENTITY);
        for (Object value : values.values()) {
            if (value == null)
                continue;
            if (list)
                targetIds.addAll((List<?>) value);
            else
                targetIds.add(value);
        }
        targetIds.remove(null);
        var child = field.getChildFetcher(true);
        var targetType = prop.getTargetType();
        boolean idOnly = child == null || (child.getFieldMap().size() == 1 &&
                ((FetcherImplementor<?>) child).__getTypeBranchFetcherMap().isEmpty());
        CompletionStage<List<?>> targets;
        if (idOnly && ((ReactiveJSqlClientImplementor) bound).getFilters().getTargetFilter(prop) == null) {
            targets = completedFuture(targetIds.stream().map(id -> ImmutableObjects.makeIdOnly(targetType, id)).toList());
        } else {
            Fetcher<?> fetcher = child != null ? child : new FetcherImpl<>(targetType.getJavaClass());
            targets = bound.findByIds(fetcher, targetIds).thenApply(rows -> rows);
        }
        return targets.thenApply(rows -> {
            var byId = new HashMap<Object, Object>();
            for (Object entity : rows)
                byId.put(Ids.idOf((ImmutableSpi) entity), entity);
            // Keep the cached resolver values as IDs, independent of the requested projection.
            var loaded = new LinkedHashMap<>(values);
            loaded.replaceAll((id, value) -> {
                if (!list)
                    return byId.get(value);
                if (value == null)
                    return List.of();
                return ((List<?>) value).stream().map(byId::get).filter(Objects::nonNull).toList();
            });
            return loaded;
        });
    }
}
