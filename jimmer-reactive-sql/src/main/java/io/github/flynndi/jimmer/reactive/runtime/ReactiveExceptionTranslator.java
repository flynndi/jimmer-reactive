package io.github.flynndi.jimmer.reactive.runtime;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.ExecutorContext;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

/**
 * Translates a specific exception after SQL execution and any savepoint recovery.
 * Declare the exception type on a class or anonymous implementation, since a lambda erases it.
 * Return null or the same exception to stop translation. A save command can replace the client
 * translator for its declared exception type without changing other commands.
 */
public interface ReactiveExceptionTranslator<E extends Exception> {

    @Nullable
    Exception translate(E exception, @Nullable Args args);

    /** Rendered SQL and the single statement's Jimmer variables before driver binding. Batches omit variables. */
    record Args(ReactiveJSqlClient sqlClient, String sql, ExecutionPurpose purpose, @Nullable ExecutorContext ctx,
            List<Object> variables) {
        public Args {
            variables = Collections.unmodifiableList(new ArrayList<>(variables));
        }

        public Args(ReactiveJSqlClient sqlClient, String sql, ExecutionPurpose purpose, @Nullable ExecutorContext ctx) {
            this(sqlClient, sql, purpose, ctx, List.of());
        }
    }

    static @Nullable ReactiveExceptionTranslator<Exception> of(
            @Nullable Collection<? extends ReactiveExceptionTranslator<?>> translators) {
        return of(translators, Object::getClass);
    }

    static @Nullable ReactiveExceptionTranslator<Exception> of(
            @Nullable Collection<? extends ReactiveExceptionTranslator<?>> translators, AopProxyProvider aop) {
        return translators == null || translators.isEmpty() ? null : ReactiveRuntimeExceptionTranslator.of(translators, aop);
    }
}
