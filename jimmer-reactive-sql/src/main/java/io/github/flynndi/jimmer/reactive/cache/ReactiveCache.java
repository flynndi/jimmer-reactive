package io.github.flynndi.jimmer.reactive.cache;

import org.jspecify.annotations.Nullable;

import java.util.*;
import java.util.concurrent.CompletionStage;

/**
 * Asynchronous storage for one entity type or property. Keys are entity or owner IDs.
 * Implementations must partition entries by the entire scope and never block the event loop.
 */
public interface ReactiveCache<K, V> {

    record Scope(String dataSource, SortedMap<String, Object> parameters, List<String> filters) {
        public Scope {
            Objects.requireNonNull(dataSource, "dataSource");
            parameters = Collections.unmodifiableSortedMap(new TreeMap<>(parameters));
            filters = List.copyOf(filters);
        }
    }

    /** Absent keys are misses. A present null is a cached negative result. */
    record Snapshot<K, V>(Map<K, V> values, Object version) {
        public Snapshot {
            values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
            Objects.requireNonNull(version, "version");
        }
    }

    /** Capture values and a shared backend version in one atomic read, including on an empty result. */
    CompletionStage<Snapshot<K, V>> getAll(Scope scope, Collection<K> keys);

    /**
     * Compare and write atomically in the shared backend. Return false if an invalidation has
     * intervened. The old reader can still use its result but must never retry with a new version.
     */
    CompletionStage<Boolean> putAllIfUnchanged(Scope scope, Map<K, V> values, Object version);

    /** Evict all parameter variants and advance the version even if none of the keys exist. */
    CompletionStage<Void> deleteAll(String dataSource, Collection<K> keys, @Nullable Object reason);

    /** Evict this data source and advance the shared version, fencing in-flight misses on every node. */
    CompletionStage<Void> invalidateAll(String dataSource);

    default boolean isParameterized() {
        return true;
    }
}
