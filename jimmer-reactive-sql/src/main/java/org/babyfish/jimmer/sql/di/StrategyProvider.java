// Jimmer Reactive: Share default generator construction with the reactive metadata context.
package org.babyfish.jimmer.sql.di;

import java.lang.reflect.Constructor;

public interface StrategyProvider<T> {

    @SuppressWarnings("unchecked")
    static <T> T newDefaultInstance(Class<T> type) throws Exception {
        Constructor<?> constructor = null;
        try {
            constructor = type.getConstructor();
        } catch (NoSuchMethodException ex) {
            // Do nothing
        }
        if (constructor != null) {
            return (T) constructor.newInstance();
        }
        throw new IllegalArgumentException(
                "Illegal type \"" +
                        type.getName() +
                        "\", it is not manged by IOC framework but does not support default constructor"
        );
    }
}
