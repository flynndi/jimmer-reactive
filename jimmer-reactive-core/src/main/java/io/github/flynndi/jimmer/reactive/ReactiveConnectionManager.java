package io.github.flynndi.jimmer.reactive;

import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;

public interface ReactiveConnectionManager {

    /**
     * Uses the caller's connection as-is. Only a null connection delegates
     * to the manager for acquisition and release.
     */
    default <R> CompletionStage<R> execute(
            @Nullable ReactiveConnection existing,
            Function<ReactiveConnection, CompletionStage<R>> work
    ) {
        return existing != null ? work.apply(existing) : execute(work);
    }

    /**
     * Provides a managed connection for the duration of the returned work stage.
     */
    <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work);

    /**
     * Borrows one connection per operation and waits for its asynchronous
     * release before completing the operation. Explicit connections bypass both callbacks.
     */
    static <C extends ReactiveConnection> ReactiveConnectionManager of(
            Supplier<? extends CompletionStage<C>> acquire,
            Function<? super C, ? extends CompletionStage<Void>> release
    ) {
        Objects.requireNonNull(acquire, "acquire");
        Objects.requireNonNull(release, "release");
        return new ReactiveConnectionManager() {
            @Override
            public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
                Objects.requireNonNull(work, "work");
                return acquire.get().thenCompose(connection -> {
                    // Capture synchronous callback failures in the same stage as async failures.
                    CompletionStage<R> result = CompletableFuture.completedFuture(connection).thenCompose(work);
                    // Release on either outcome, then forward the completed work stage.
                    return result.handle((value, error) ->
                            release.apply(connection).thenCompose(ignored -> result)
                    ).thenCompose(Function.identity());
                });
            }
        };
    }
}
