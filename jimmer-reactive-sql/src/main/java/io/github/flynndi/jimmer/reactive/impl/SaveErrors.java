package io.github.flynndi.jimmer.reactive.impl;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnection.Savepoint;
import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;

final class SaveErrors {

    static <R> CompletionStage<R> execute(StatementExecution statements, ReactiveJSqlClientImplementor client,
            @Nullable ImmutableSpi entity, SaveMode mode, boolean translatable, Supplier<CompletionStage<R>> work) {
        if (!translatable) {
            return work.get();
        }
        var connection = statements.connection();
        boolean transactional = connection.isTransactionActive();
        boolean aborts = client.getDialect().isTransactionAbortedByError();
        CompletionStage<@Nullable Savepoint> point = transactional && aborts
                ? invoke(connection::createSavepoint)
                : CompletableFuture.completedFuture(null);
        return point.thenCompose(savepoint -> invoke(work).handle((result, error) -> {
            if (error == null) {
                return release(savepoint, result);
            }
            var original = unwrap(error);
            var conflict = translate(connection, original);
            Throwable reported = conflict != null ? conflict : original;
            // A new autocommit statement could observe unrelated changes. An aborted transaction needs recovery.
            if (!transactional || (aborts && savepoint == null)) {
                return CompletableFuture.<R> failedFuture(reported);
            }
            // Cleanup must run even when the caller cancelled. A failed rollback forbids investigation.
            CompletionStage<Throwable> recovery = rollback(savepoint).thenCompose(ignored -> {
                if (conflict == null || entity == null || statements.cancelled().getAsBoolean() ||
                        !connection.isTransactionActive()) {
                    return CompletableFuture.completedFuture(reported);
                }
                return invoke(() -> ReactiveEntityInvestigator.investigate(
                        statements.forInvestigation(), client, entity, mode, conflict))
                        .exceptionallyCompose(investigationError -> {
                            suppress(reported, unwrap(investigationError));
                            // The diagnostic SELECT may itself have aborted the transaction.
                            return rollback(savepoint).thenApply(unused -> reported);
                        });
            });
            return recovery.thenCompose(diagnosis -> release(savepoint, diagnosis))
                    .handle((diagnosis, cleanupError) -> {
                        if (cleanupError != null) {
                            suppress(reported, unwrap(cleanupError));
                        }
                        return CompletableFuture.<R> failedFuture(cleanupError == null ? diagnosis : reported);
                    }).thenCompose(Function.identity());
        }).thenCompose(Function.identity()));
    }

    private static CompletionStage<Void> rollback(@Nullable Savepoint savepoint) {
        return savepoint == null ? CompletableFuture.completedFuture(null) : invoke(savepoint::rollback);
    }

    private static <T> CompletionStage<T> release(@Nullable Savepoint savepoint, T value) {
        return savepoint == null ? CompletableFuture.completedFuture(value)
                : invoke(savepoint::release).thenApply(ignored -> value);
    }

    private static @Nullable UniqueConstraintViolation translate(
            ReactiveConnection connection, Throwable failure) {
        try {
            return connection.uniqueConstraintViolation(failure);
        } catch (RuntimeException translationError) {
            suppress(failure, translationError);
            return null;
        }
    }

    private static <T> CompletionStage<T> invoke(Supplier<CompletionStage<T>> work) {
        try {
            return work.get();
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static void suppress(Throwable failure, Throwable secondary) {
        if (failure != secondary) {
            failure.addSuppressed(secondary);
        }
    }

    private static Throwable unwrap(Throwable failure) {
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return failure;
    }
}
