package io.github.flynndi.jimmer.reactive;

import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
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
        Objects.requireNonNull(work, "work");
        return executeCancellable(existing, (connection, cancelled) -> work.apply(connection));
    }

    /**
     * Provides a managed connection for the duration of the returned work stage.
     * Custom implementations own the lifecycle of direct calls to this method.
     * The two-argument entry points guard the callback and isolate cancellation.
     */
    <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work);

    /**
     * Check the supplied cancellation signal before scheduling each subsequent statement.
     * Work already submitted to the driver must stay in the returned chain until it settles.
     */
    default <R> CompletionStage<R> executeCancellable(
            @Nullable ReactiveConnection existing,
            BiFunction<ReactiveConnection, BooleanSupplier, CompletionStage<R>> work
    ) {
        Objects.requireNonNull(work, "work");
        return detached(cancelled -> existing != null
                ? work.apply(existing, cancelled)
                : execute(connection -> runWork(connection, cancelled, work)));
    }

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
                return execute(null, work);
            }

            @Override
            public <R> CompletionStage<R> executeCancellable(
                    @Nullable ReactiveConnection existing,
                    BiFunction<ReactiveConnection, BooleanSupplier, CompletionStage<R>> work
            ) {
                if (existing != null) {
                    return ReactiveConnectionManager.super.executeCancellable(existing, work);
                }
                Objects.requireNonNull(work, "work");
                return detached(cancelled -> invoke(acquire).thenCompose(connection -> {
                    Objects.requireNonNull(connection, "Acquisition returned no connection");
                    return releaseAfter(runWork(connection, cancelled, work), () -> release.apply(connection));
                }));
            }
        };
    }

    private static <R> CompletionStage<R> runWork(
            ReactiveConnection connection,
            BooleanSupplier cancelled,
            BiFunction<ReactiveConnection, BooleanSupplier, CompletionStage<R>> work
    ) {
        return cancelled.getAsBoolean()
                ? CompletableFuture.failedFuture(new CancellationException())
                : invoke(() -> work.apply(connection, cancelled));
    }

    // Only expose the result. Cancelling the internal chain could skip release on a late acquisition.
    private static <R> CompletionStage<R> detached(Function<BooleanSupplier, CompletionStage<R>> start) {
        CompletableFuture<R> result = new CompletableFuture<>();
        invoke(() -> start.apply(result::isCancelled)).whenComplete((value, error) -> {
            if (error == null) {
                result.complete(value);
            } else {
                result.completeExceptionally(unwrap(error));
            }
        });
        return result;
    }

    private static <R> CompletionStage<R> releaseAfter(
            CompletionStage<R> work, Supplier<? extends CompletionStage<Void>> release
    ) {
        return work.handle((value, workError) -> {
            CompletionStage<Void> released = invoke(release);
            if (workError != null) {
                released = released.exceptionally(releaseError -> {
                    Throwable primary = unwrap(workError);
                    Throwable secondary = unwrap(releaseError);
                    if (primary != secondary) {
                        primary.addSuppressed(secondary);
                    }
                    return null;
                });
            }
            return released.thenCompose(ignored -> work);
        }).thenCompose(Function.identity());
    }

    private static Throwable unwrap(Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null) {
            error = error.getCause();
        }
        return error;
    }

    private static <T> CompletionStage<T> invoke(Supplier<? extends CompletionStage<T>> callback) {
        try {
            return Objects.requireNonNull(callback.get(), "Callback returned no stage");
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }
}
