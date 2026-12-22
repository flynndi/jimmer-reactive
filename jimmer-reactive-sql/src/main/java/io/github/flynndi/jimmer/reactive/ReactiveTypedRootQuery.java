package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/** Terminals shared by configured and merged queries. */
public interface ReactiveTypedRootQuery<R> {

    CompletionStage<List<R>> execute();

    /** Stream using the client's default batch size. See {@link #stream(int)}. */
    Flow.Publisher<@NonNull R> stream();

    /**
     * Each subscription executes this read-only query on first demand. Keep the transaction
     * open throughout consumption. Fetchers and transient resolvers that need further queries
     * require a connection that can run them while the cursor is paused. In that case each
     * batch is assembled before delivery, bounded by demand and batchSize. A row cannot be null.
     *
     * @param batchSize positive fetch size, independent of the query's row limit
     */
    Flow.Publisher<@NonNull R> stream(int batchSize);

    /** Requires exactly one row. */
    CompletionStage<R> fetchOne();

    /** Returns null for no rows and rejects multiple rows. */
    CompletionStage<@Nullable R> fetchOneOrNull();

    CompletionStage<R> fetchFirst();

    CompletionStage<@Nullable R> fetchFirstOrNull();

    ReactiveTypedRootQuery<R> union(ReactiveTypedRootQuery<R> other);

    ReactiveTypedRootQuery<R> unionAll(ReactiveTypedRootQuery<R> other);
}
