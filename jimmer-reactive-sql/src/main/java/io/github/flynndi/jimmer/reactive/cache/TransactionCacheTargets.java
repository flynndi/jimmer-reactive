package io.github.flynndi.jimmer.reactive.cache;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.jspecify.annotations.Nullable;

import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;

/** Resolve the client after construction. Acknowledge only after all targets have succeeded. */
public record TransactionCacheTargets(
        Supplier<ReactiveCaches> caches,
        @Nullable Supplier<ReactiveCacheInvalidator> sink
) implements ReactiveCacheInvalidator {

    public boolean isEmpty() {
        return caches.get().isEmpty() && sink == null;
    }

    @Override
    public CompletionStage<Void> invalidateAll() {
        return deliver(ReactiveCacheInvalidator::invalidateAll);
    }

    @Override
    public CompletionStage<Void> invalidateKeys(
            ImmutableType owner, @Nullable ImmutableProp property, Set<?> keys, @Nullable String reason
    ) {
        return deliver(target -> target.invalidateKeys(owner, property, keys, reason));
    }

    private CompletionStage<Void> deliver(Function<ReactiveCacheInvalidator, CompletionStage<Void>> invalidate) {
        var cleared = invalidate.apply(caches.get());
        return sink == null ? cleared : cleared.thenCompose(ignored -> invalidate.apply(sink.get()));
    }
}
