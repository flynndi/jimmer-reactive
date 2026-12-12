package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ExecutorContext;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** One operation's statements are sequential. Only translate after savepoint recovery and diagnosis. */
final class FailureTranslation {
    private final ReactiveJSqlClient client;
    private final ReactiveExceptionTranslator<Exception> translator;
    private final @Nullable ExecutorContext context;
    private ReactiveExceptionTranslator.@Nullable Args args;

    FailureTranslation(ReactiveJSqlClient client, ReactiveExceptionTranslator<Exception> translator,
                       @Nullable ExecutorContext context) {
        this.client = client;
        this.translator = translator;
        this.context = context;
    }

    void statement(String sql, ExecutionPurpose purpose) {
        args = new ReactiveExceptionTranslator.Args(client, sql, purpose, context);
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

    private Throwable translate(Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null) {
            error = error.getCause();
        }
        // withConnection itself runs no SQL. Its nested commands already handle their own failures.
        if (args == null || !(error instanceof Exception exception) || error instanceof CancellationException) {
            return error;
        }
        Exception translated;
        try {
            translated = translator.translate(exception, args);
        } catch (RuntimeException failure) {
            translated = failure;
        }
        if (translated == null || translated == exception) {
            return error;
        }
        if (translated.getCause() != error) {
            translated.addSuppressed(error);
        }
        return translated instanceof RuntimeException ? translated :
                new ExecutionException("Translated SQL exception", translated);
    }
}
