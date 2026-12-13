package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

/** Terminals shared by configured and merged queries. */
public interface ReactiveTypedRootQuery<R> {

    CompletionStage<List<R>> execute();

    /** Requires exactly one row. */
    CompletionStage<R> fetchOne();

    /** Returns null for no rows and rejects multiple rows. */
    CompletionStage<@Nullable R> fetchOneOrNull();

    CompletionStage<R> fetchFirst();

    CompletionStage<@Nullable R> fetchFirstOrNull();

    ReactiveTypedRootQuery<R> union(ReactiveTypedRootQuery<R> other);

    ReactiveTypedRootQuery<R> unionAll(ReactiveTypedRootQuery<R> other);
}
