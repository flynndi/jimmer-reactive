package io.github.flynndi.jimmer.reactive.quarkus.cache;

import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.smallrye.mutiny.Uni;

/** Transactional invalidations for one managed data source. */
public interface ReactiveCacheFlusher {

    /** Operator for recording explicit object or property keys in the caller's transaction. */
    ReactiveTransactionCacheOperator operator();

    /** Consume a batch in an independent transaction on subscription. */
    Uni<Integer> flush();
}
