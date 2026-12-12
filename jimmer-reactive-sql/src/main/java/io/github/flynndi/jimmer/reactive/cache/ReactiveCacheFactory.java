// Jimmer Reactive: Adapt CacheFactory's four regions to asynchronous, conditional writes.
package io.github.flynndi.jimmer.reactive.cache;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.jspecify.annotations.Nullable;

/** Return a distinct region per type or property, or null to bypass caching for that region. */
public interface ReactiveCacheFactory {

    default @Nullable ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
        return null;
    }

    default @Nullable ReactiveCache<?, ?> createAssociatedIdCache(ImmutableProp prop) {
        return null;
    }

    default @Nullable ReactiveCache<?, ?> createAssociatedIdListCache(ImmutableProp prop) {
        return null;
    }

    default @Nullable ReactiveCache<?, ?> createResolverCache(ImmutableProp prop) {
        return null;
    }
}
