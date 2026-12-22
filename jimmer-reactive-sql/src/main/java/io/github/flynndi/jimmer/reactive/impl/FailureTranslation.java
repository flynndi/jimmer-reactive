package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ExecutorContext;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

/** One operation's statements are sequential. Only translate after savepoint recovery and diagnosis. */
final class FailureTranslation {
    private final ReactiveJSqlClient client;
    private final ReactiveExceptionTranslator<Exception> translator;
    private final @Nullable ExecutorContext context;
    private @Nullable String sql;
    private ExecutionPurpose purpose;
    private List<Object> variables;

    FailureTranslation(ReactiveJSqlClient client, ReactiveExceptionTranslator<Exception> translator,
            @Nullable ExecutorContext context) {
        this.client = client;
        this.translator = translator;
        this.context = context;
    }

    void statement(String sql, ExecutionPurpose purpose, List<Object> variables) {
        this.sql = sql;
        this.purpose = purpose;
        this.variables = variables;
    }

    // After successful lookups, the next read belongs to the open root statement again.
    // Leave a failed lookup in place so the translator sees its SQL and bindings.
    <T> CompletionStage<T> duringStream(Supplier<CompletionStage<T>> work) {
        var rootSql = sql;
        var rootPurpose = purpose;
        var rootVariables = variables;
        return work.get().thenApply(result -> {
            statement(rootSql, rootPurpose, rootVariables);
            return result;
        });
    }

    <T> CompletionStage<T> execute(StatementExecution statements, Supplier<CompletionStage<T>> work) {
        CompletionStage<T> stage;
        try {
            stage = work.get();
        } catch (RuntimeException failure) {
            stage = CompletableFuture.failedFuture(failure);
        }
        return stage.exceptionallyCompose(error -> CompletableFuture.failedFuture(
                statements.cancelled().getAsBoolean() ? error : translate(error)));
    }

    static Throwable unwrap(Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null) {
            error = error.getCause();
        }
        return error;
    }

    private Throwable translate(Throwable error) {
        error = unwrap(error);
        // withConnection itself runs no SQL. Its nested commands already handle their own failures.
        if (sql == null || !(error instanceof Exception exception) || error instanceof CancellationException) {
            return error;
        }
        Exception translated;
        try {
            // Snapshot parameters only on failure, including nullable bind values.
            translated = translator.translate(exception,
                    new ReactiveExceptionTranslator.Args(client, sql, purpose, context, variables));
        } catch (RuntimeException failure) {
            translated = failure;
        }
        if (translated == null || translated == exception) {
            return error;
        }
        if (translated.getCause() != error) {
            translated.addSuppressed(error);
        }
        return translated instanceof RuntimeException ? translated
                : new ExecutionException("Translated SQL exception", translated);
    }
}
