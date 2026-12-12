// Jimmer Reactive: Resolve the most specific translator against CDI target classes and invoke the proxy.
package io.github.flynndi.jimmer.reactive.runtime;

import org.babyfish.jimmer.lang.Generics;
import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.jspecify.annotations.Nullable;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.CancellationException;

final class ReactiveRuntimeExceptionTranslator implements ReactiveExceptionTranslator<Exception> {

    private final Map<Class<?>, ReactiveExceptionTranslator<Exception>> translators;

    private ReactiveRuntimeExceptionTranslator(Map<Class<?>, ReactiveExceptionTranslator<Exception>> translators) {
        this.translators = Map.copyOf(translators);
    }

    @SuppressWarnings("unchecked")
    static @Nullable ReactiveRuntimeExceptionTranslator of(
            Collection<? extends ReactiveExceptionTranslator<?>> translators, AopProxyProvider aop) {
        Map<Class<?>, ReactiveExceptionTranslator<Exception>> byType = new HashMap<>();
        for (var translator : translators) {
            if (translator instanceof ReactiveRuntimeExceptionTranslator composite) {
                byType.putAll(composite.translators);
            } else if (translator != null) {
                var target = aop.getTargetClass(translator);
                Class<?> type = target != null ? target : translator.getClass();
                var arguments = Generics.getTypeArguments(type, ReactiveExceptionTranslator.class);
                if (arguments.length == 0 || !(arguments[0] instanceof Class<?> exceptionType) ||
                        !Exception.class.isAssignableFrom(exceptionType) ||
                        exceptionType == Exception.class || exceptionType == RuntimeException.class) {
                    throw new IllegalArgumentException(type.getName() +
                            " must specify a concrete exception type more specific than Exception or RuntimeException");
                }
                byType.put(exceptionType, (ReactiveExceptionTranslator<Exception>) translator);
            }
        }
        return byType.isEmpty() ? null : new ReactiveRuntimeExceptionTranslator(byType);
    }

    @Override
    public Exception translate(Exception exception, @Nullable Args args) {
        var handled = new HashSet<Class<?>>();
        while (!(exception instanceof CancellationException)) {
            Class<?> type = exception.getClass();
            while (type != Exception.class && !translators.containsKey(type)) {
                type = type.getSuperclass();
            }
            // Mark the registered type so sibling exceptions cannot re-enter the same translator.
            if (type == Exception.class || !handled.add(type)) {
                break;
            }
            Exception next = translators.get(type).translate(exception, args);
            if (next == null || next == exception) {
                break;
            }
            exception = next;
        }
        return exception;
    }
}
