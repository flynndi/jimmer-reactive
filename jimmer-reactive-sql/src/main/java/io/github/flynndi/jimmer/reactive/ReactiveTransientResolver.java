package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.lang.Ref;
import org.jspecify.annotations.Nullable;

import java.util.Collection;
import java.util.Map;
import java.util.SortedMap;
import java.util.concurrent.CompletionStage;

/** Resolves a batch of @Transient values using the client bound to the current query. */
@FunctionalInterface
public interface ReactiveTransientResolver<ID, V> {

    /** Association values are target IDs or lists of target IDs, as in Jimmer's TransientResolver. */
    CompletionStage<Map<ID, V>> resolve(Collection<ID> ids, ReactiveJSqlClient client);

    default V getDefaultValue() {
        return null;
    }

    /** As in Jimmer, null disables caching, an empty reference means no filter parameters. */
    default @Nullable Ref<SortedMap<String, Object>> getParameterMapRef() {
        return Ref.empty();
    }
}
