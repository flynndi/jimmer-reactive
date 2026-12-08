package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.util.Iterator;

/** A cursor over already materialized rows for Jimmer's index-based readers. */
final class MemoryResultSet implements InvocationHandler {

    private final Iterator<ReactiveResultSet.Row> rows;
    private ReactiveResultSet.@Nullable Row current;
    private boolean wasNull;

    private MemoryResultSet(ReactiveResultSet result) {
        rows = result.rows().iterator();
    }

    static ResultSet open(ReactiveResultSet result) {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(), new Class<?>[]{ResultSet.class}, new MemoryResultSet(result)
        );
    }

    @Override
    public @Nullable Object invoke(Object proxy, Method method, Object @Nullable [] args) {
        return switch (method.getName()) {
            case "next" -> {
                current = rows.hasNext() ? rows.next() : null;
                yield current != null;
            }
            case "close" -> null; // No driver cursor or statement to release.
            case "wasNull" -> wasNull;
            case "getInt", "getLong", "getString" -> {
                if (!(args[0] instanceof Integer index)) {
                    throw new UnsupportedOperationException("Column names are not supported");
                }
                if (current == null || index < 1) {
                    throw new IllegalStateException("Invalid row or column index " + index);
                }
                Object value = current.get(index - 1);
                wasNull = value == null;
                yield switch (method.getName()) {
                    case "getInt" -> wasNull ? 0 : ((Number) value).intValue();
                    case "getLong" -> wasNull ? 0L : ((Number) value).longValue();
                    default -> (String) value;
                };
            }
            default -> throw new UnsupportedOperationException("Unsupported ResultSet method " + method);
        };
    }
}
