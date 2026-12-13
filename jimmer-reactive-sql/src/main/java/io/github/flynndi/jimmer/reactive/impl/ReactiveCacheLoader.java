package io.github.flynndi.jimmer.reactive.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.util.*;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

import org.babyfish.jimmer.lang.Ref;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback.Reason;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.impl.FilterManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache.Scope;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches;

/** One cache region and filter scope for a single read. */
record ReactiveCacheLoader(
        ReactiveCache<Object, Object> cache, Scope scope,
        BooleanSupplier cancelled, Supplier<@Nullable Scope> currentScope) {

    static @Nullable Scope objectScope(ReactiveJSqlClientImplementor client, ImmutableType type) {
        var filters = client.getFilters();
        var ref = filters.getParameterMapRef(type);
        if (ref == null)
            return null;
        return new Scope(client.getCaches().getDataSource(),
                ref.getValue() != null ? ref.getValue() : Collections.emptySortedMap(),
                FilterManager.cacheFilterTypes(filters.getFilter(type)));
    }

    static void checkScope(@Nullable Scope expected, @Nullable Scope actual) {
        if (!Objects.equals(expected, actual)) {
            throw new IllegalStateException("Cache filter parameters changed during an asynchronous query");
        }
    }

    static @Nullable ReactiveCacheLoader object(
            ReactiveJSqlClientImplementor client, StatementExecution statements, ImmutableType type) {
        var caches = client.getCaches();
        var cache = caches.getObjectCache(type);
        if (cache == null)
            return null;
        return create(caches, cache, type.getIdProp(), statements.cancelled(), () -> objectScope(client, type));
    }

    static @Nullable ReactiveCacheLoader property(
            ReactiveJSqlClientImplementor client, StatementExecution statements, Field field) {
        return forField(client, statements.cancelled(), field, null);
    }

    static @Nullable ReactiveCacheLoader resolver(
            ReactiveJSqlClientImplementor client, BooleanSupplier cancelled, Field field,
            ReactiveTransientResolver<?, ?> resolver) {
        return forField(client, cancelled, field, resolver);
    }

    private static @Nullable ReactiveCacheLoader forField(
            ReactiveJSqlClientImplementor client, BooleanSupplier cancelled, Field field,
            @Nullable ReactiveTransientResolver<?, ?> resolver) {
        var prop = field.getProp();
        var caches = client.getCaches();
        var cache = caches.getPropertyCache(prop);
        if (cache == null)
            return null;
        if (field.getFilter() != null || field.getLimit() != Integer.MAX_VALUE || field.getOffset() != 0) {
            return abandon(caches, prop, Reason.FIELD_FILTER_USED);
        }
        return create(caches, cache, prop, cancelled, () -> fieldScope(client, prop, resolver));
    }

    private static @Nullable Scope fieldScope(
            ReactiveJSqlClientImplementor client, ImmutableProp prop, @Nullable ReactiveTransientResolver<?, ?> resolver) {
        var filters = client.getFilters();
        var owner = prop.getDeclaringType();
        var scope = new Parameters();
        if (!scope.add("owner.", filters.getParameterMapRef(owner), filters.getFilter(owner)) ||
                (prop.getTargetType() != null && prop.getTargetType().isEntity() &&
                        !scope.add("target.", filters.getTargetParameterMapRef(prop), filters.getTargetFilter(prop)))
                ||
                (resolver != null && !scope.add("resolver.", resolver.getParameterMapRef(), null))) {
            return null;
        }
        return new Scope(client.getCaches().getDataSource(), scope.values, scope.types);
    }

    private static final class Parameters {
        final SortedMap<String, Object> values = new TreeMap<>();
        final List<String> types = new ArrayList<>();

        boolean add(String prefix, @Nullable Ref<SortedMap<String, Object>> ref, @Nullable Filter<?> filter) {
            if (ref == null)
                return false;
            if (ref.getValue() != null)
                ref.getValue().forEach((k, v) -> values.put(prefix + k, v));
            for (String type : FilterManager.cacheFilterTypes(filter))
                types.add(prefix + type);
            return true;
        }
    }

    private static @Nullable ReactiveCacheLoader create(
            ReactiveCaches caches, ReactiveCache<Object, Object> cache, ImmutableProp prop, BooleanSupplier cancelled,
            Supplier<@Nullable Scope> currentScope) {
        var scope = currentScope.get();
        if (scope == null)
            return abandon(caches, prop, Reason.CACHEABLE_FILTER_REQUIRED);
        if (!scope.parameters().isEmpty() && !cache.isParameterized()) {
            return abandon(caches, prop, Reason.PARAMETERIZED_CACHE_REQUIRED);
        }
        return new ReactiveCacheLoader(cache, scope, cancelled, currentScope);
    }

    private static @Nullable ReactiveCacheLoader abandon(ReactiveCaches caches, ImmutableProp prop, Reason reason) {
        var callback = caches.getAbandonedCallback();
        if (callback != null)
            callback.abandoned(prop, reason);
        return null;
    }

    CompletionStage<Map<Object, Object>> load(
            Collection<?> ids, Function<List<Object>, CompletionStage<Map<Object, Object>>> loader) {
        return load(ids, loader, Function.identity());
    }

    CompletionStage<Map<Object, Object>> load(
            Collection<?> ids, Function<List<Object>, CompletionStage<Map<Object, Object>>> loader,
            Function<Object, @Nullable Object> project) {
        checkCancelled();
        var keys = new LinkedHashSet<Object>(ids);
        return cache.getAll(scope, keys).thenCompose(snapshot -> {
            checkCancelled();
            // A partial miss renders another query. It must see the same tenant as the lookup.
            checkScope(scope, currentScope.get());
            var result = new LinkedHashMap<Object, Object>();
            var missing = new ArrayList<Object>();
            for (Object key : keys) {
                Object value = snapshot.values().get(key);
                Object projected = value != null ? project.apply(value) : null;
                // Only a present null is a negative hit. A failed projection needs more columns.
                if (!snapshot.values().containsKey(key) || value != null && projected == null) {
                    missing.add(key);
                }
                result.put(key, projected);
            }
            if (missing.isEmpty())
                return completedFuture(result);
            checkCancelled();
            return loader.apply(missing).thenCompose(loaded -> {
                checkCancelled();
                checkScope(scope, currentScope.get());
                var updates = new LinkedHashMap<Object, Object>();
                for (Object key : missing) {
                    Object value = loaded.get(key);
                    updates.put(key, value);
                    result.put(key, value);
                }
                // SQL equality can be wider than Java equality (e.g. padded CHAR keys).
                // Preserve the rows returned by the database without caching false negatives.
                if (!updates.keySet().containsAll(loaded.keySet())) {
                    result.putAll(loaded);
                    return completedFuture(result);
                }
                return cache.putAllIfUnchanged(scope, updates, snapshot.version()).thenApply(written -> {
                    checkCancelled();
                    checkScope(scope, currentScope.get());
                    return result;
                });
            });
        });
    }

    private void checkCancelled() {
        if (cancelled.getAsBoolean())
            throw new CancellationException();
    }
}
