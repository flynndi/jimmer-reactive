package io.github.flynndi.jimmer.reactive;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/** Terminals shared by configured and merged queries. */
public interface ReactiveTypedRootQuery<R> {

    CompletionStage<List<R>> execute();

    /**
     * Stream within an active transaction using the client's default batch size.
     * The driver may prefetch or buffer the entire result. See {@link #stream(int)}.
     */
    Flow.Publisher<@NonNull R> stream();

    /**
     * Each subscription executes this read-only query on first demand. Keep the transaction
     * open throughout consumption. A row cannot be null.
     *
     * <p>
     * Delivery respects demand. The driver may ignore the fetch size or buffer the entire
     * result. Cancellation stops delivery, but the driver may still drain the response.
     * Use a query limit to restrict the number of rows returned by SQL.
     *
     * <p>
     * Fetchers and transient resolvers that need additional queries require a connection
     * that can run them while the root stream is paused. Each such batch is assembled before
     * delivery and is bounded by demand and {@code batchSize}.
     *
     * @param batchSize positive preferred fetch size and maximum assembly batch size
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
