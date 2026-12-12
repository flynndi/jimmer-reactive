package io.github.flynndi.jimmer.reactive.cache;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.jspecify.annotations.Nullable;

import java.util.Set;
import java.util.concurrent.CompletionStage;

/** Asynchronous, idempotent operations on the caches of a single data source. */
@FunctionalInterface
public interface ReactiveCacheInvalidator {

    /** Evict all object and property entries, including entries held by other application instances. */
    CompletionStage<Void> invalidateAll();

    /** A null property identifies the object cache; property keys are IDs of their owners. */
    default CompletionStage<Void> invalidateKeys(
            ImmutableType owner, @Nullable ImmutableProp property, Set<?> keys, @Nullable String reason
    ) {
        return invalidateAll();
    }
}
