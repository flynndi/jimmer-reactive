package io.github.flynndi.jimmer.reactive.runtime;

import java.util.Collection;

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

    /** The driver SQL and its purpose, with the application call site captured before connection acquisition. */
    record Args(ReactiveJSqlClient sqlClient, String sql, ExecutionPurpose purpose, @Nullable ExecutorContext ctx) {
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
