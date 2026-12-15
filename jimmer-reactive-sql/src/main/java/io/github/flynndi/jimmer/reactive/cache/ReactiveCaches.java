// Jimmer Reactive: Share CacheConfig's factory selection across query reads and transaction invalidation.
package io.github.flynndi.jimmer.reactive.cache;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.util.*;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.cache.CompositeCacheAbandonedCallback;
import org.babyfish.jimmer.sql.cache.FilterStateAware;
import org.babyfish.jimmer.sql.filter.impl.FilterManager;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.jspecify.annotations.Nullable;

/** The regions of one data source, shared by every view of the same SQL client. */
public final class ReactiveCaches implements ReactiveCacheInvalidator {

    /** Cache scope and invalidation log partition when no data source name is supplied. */
    public static final String DEFAULT_DATA_SOURCE = "default";

    private final String dataSource;
    private final Map<ImmutableType, ReactiveCache<?, ?>> objects = new LinkedHashMap<>();
    private final Map<ImmutableProp, ReactiveCache<?, ?>> properties = new LinkedHashMap<>();
    private final @Nullable CacheAbandonedCallback callback;

    public ReactiveCaches(String dataSource, EntityManager entities, String microServiceName, FilterManager filters,
            @Nullable ReactiveCacheFactory factory, Collection<CacheAbandonedCallback> callbacks) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        callback = CompositeCacheAbandonedCallback.combine(callbacks);
        if (factory == null)
            return;
        var types = entities.getAllTypes(microServiceName);
        if (factory instanceof FilterStateAware aware) {
            var affected = filters.getAffectedTypes(types);
            aware.setFilterState(affected::contains);
        }
        // Register even cold regions: another instance might have populated them already.
        for (var type : types) {
            if (!type.isEntity())
                continue;
            var objectCache = factory.createObjectCache(type);
            if (objectCache != null)
                objects.put(type, objectCache);
            for (var prop : type.getProps().values()) {
                if (prop.getSqlTemplate() != null || prop.isRemote() || properties.containsKey(prop))
                    continue;
                ReactiveCache<?, ?> cache;
                if (prop.hasTransientResolver()) {
                    cache = factory.createResolverCache(prop);
                } else if (prop.isReferenceList(TargetLevel.PERSISTENT)) {
                    cache = factory.createAssociatedIdListCache(prop);
                } else if (prop.isReference(TargetLevel.PERSISTENT)) {
                    cache = factory.createAssociatedIdCache(prop);
                } else {
                    continue;
                }
                if (cache != null)
                    properties.put(prop, cache);
            }
        }
    }

    public String getDataSource() {
        return dataSource;
    }

    public boolean isEmpty() {
        return objects.isEmpty() && properties.isEmpty();
    }

    public boolean hasResolverCaches() {
        return properties.keySet().stream().anyMatch(ImmutableProp::hasTransientResolver);
    }

    public @Nullable CacheAbandonedCallback getAbandonedCallback() {
        return callback;
    }

    public <K, V> @Nullable ReactiveCache<K, V> getObjectCache(Class<V> type) {
        return getObjectCache(ImmutableType.get(type));
    }

    @SuppressWarnings("unchecked")
    public <K, V> @Nullable ReactiveCache<K, V> getObjectCache(ImmutableType type) {
        return (ReactiveCache<K, V>) objects.get(type);
    }

    public <K, V> @Nullable ReactiveCache<K, V> getPropertyCache(TypedProp<?, ?> prop) {
        return getPropertyCache(prop.unwrap());
    }

    @SuppressWarnings("unchecked")
    public <K, V> @Nullable ReactiveCache<K, V> getPropertyCache(ImmutableProp prop) {
        return (ReactiveCache<K, V>) properties.get(prop);
    }

    @Override
    public CompletionStage<Void> invalidateAll() {
        var regions = new LinkedHashSet<>(objects.values());
        regions.addAll(properties.values());
        CompletionStage<Void> done = completedFuture(null);
        for (var region : regions) {
            done = done.thenCompose(ignored -> region.invalidateAll(dataSource));
        }
        return done;
    }

    @Override
    public CompletionStage<Void> invalidateKeys(
            ImmutableType owner, @Nullable ImmutableProp property, Set<?> keys, @Nullable String reason) {
        ReactiveCache<Object, ?> region = property == null ? getObjectCache(owner) : getPropertyCache(property);
        if (region == null || keys.isEmpty())
            return completedFuture(null);
        return region.deleteAll(dataSource, new LinkedHashSet<>(keys), reason);
    }
}
