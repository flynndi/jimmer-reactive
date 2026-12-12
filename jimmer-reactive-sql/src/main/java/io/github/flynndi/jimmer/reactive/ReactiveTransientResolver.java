package io.github.flynndi.jimmer.reactive;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.CompletionStage;

/** Resolves a batch of @Transient values using the client bound to the current query. */
@FunctionalInterface
public interface ReactiveTransientResolver<ID, V> {

    /** Association values are target IDs or lists of target IDs, as in Jimmer's TransientResolver. */
    CompletionStage<Map<ID, V>> resolve(Collection<ID> ids, ReactiveJSqlClient client);

    default V getDefaultValue() {
        return null;
    }
}
