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
     * to the manager for acquisition and release. A synchronous exception
     * from the work callback is reported through the returned stage.
     */
    default <R> CompletionStage<R> execute(
            @Nullable ReactiveConnection existing,
            Function<ReactiveConnection, CompletionStage<R>> work
    ) {
        return existing != null ? invoke(() -> work.apply(existing)) : execute(work);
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
                return invoke(acquire).thenCompose(connection -> {
                    Objects.requireNonNull(connection, "Acquisition returned no connection");
                    CompletionStage<R> result = invoke(() -> work.apply(connection));
                    // Release on either outcome, then forward the completed work stage.
                    return result.handle((value, error) ->
                            release.apply(connection).thenCompose(ignored -> result)
                    ).thenCompose(Function.identity());
                });
            }
        };
    }

    private static <T> CompletionStage<T> invoke(Supplier<? extends CompletionStage<T>> callback) {
        try {
            return Objects.requireNonNull(callback.get(), "Callback returned no stage");
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }
}
