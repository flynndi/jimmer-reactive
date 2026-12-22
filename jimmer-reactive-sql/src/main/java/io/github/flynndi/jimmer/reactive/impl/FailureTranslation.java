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

/** Translate once, after the operation has settled, including any recovery or stream cleanup. */
final class FailureTranslation {
    private final ReactiveJSqlClient client;
    private final ReactiveExceptionTranslator<Exception> translator;
    private final @Nullable ExecutorContext context;
    private @Nullable String sql;
    private ExecutionPurpose purpose;
    private List<Object> variables;
    private @Nullable LookupFailure lookupFailure;

    private record LookupFailure(Throwable error, ReactiveExceptionTranslator.Args args) {
    }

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

    // A root read can fail while a lookup is in flight. Only use the lookup's SQL
    // if its own failure is the one propagated after both operations settle.
    <T> CompletionStage<T> duringStream(Supplier<CompletionStage<T>> work) {
        var rootSql = sql;
        var rootPurpose = purpose;
        var rootVariables = variables;
        return invoke(work).whenComplete((result, error) -> {
            if (error != null)
                lookupFailure = new LookupFailure(unwrap(error), args());
            statement(rootSql, rootPurpose, rootVariables);
        });
    }

    <T> CompletionStage<T> execute(StatementExecution statements, Supplier<CompletionStage<T>> work) {
        return invoke(work).exceptionallyCompose(error -> CompletableFuture.failedFuture(
                statements.cancelled().getAsBoolean() ? error : translate(error)));
    }

    private static <T> CompletionStage<T> invoke(Supplier<CompletionStage<T>> work) {
        try {
            return work.get();
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    // Snapshot parameters only on failure, including nullable bind values.
    private ReactiveExceptionTranslator.Args args() {
        return new ReactiveExceptionTranslator.Args(client, sql, purpose, context, variables);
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
            translated = translator.translate(exception,
                    lookupFailure != null && lookupFailure.error() == error ? lookupFailure.args() : args());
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
