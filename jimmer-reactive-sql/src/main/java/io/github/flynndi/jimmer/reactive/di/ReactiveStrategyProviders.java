package io.github.flynndi.jimmer.reactive.di;

import java.util.function.Function;

import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;

/** Shared provider precedence and fallback for containers with different named bean APIs. */
public final class ReactiveStrategyProviders {

    private ReactiveStrategyProviders() {
    }

    @FunctionalInterface
    public interface Lookup {
        <T> @Nullable T optional(Class<T> type);

        default <T> @Nullable T strategy(Class<T> api, Class<? extends T> type) {
            return optional(type);
        }
    }

    public static void configure(
            ReactiveJSqlClient.Builder builder, Lookup beans,
            Function<String, UserIdGenerator<?>> ids,
            Function<String, LogicalDeletedValueGenerator<?>> deleted,
            Function<String, ReactiveTransientResolver<?, ?>> resolvers) {
        var id = beans.optional(ReactiveUserIdGeneratorProvider.class);
        var deletion = beans.optional(ReactiveLogicalDeletedValueGeneratorProvider.class);
        var resolver = beans.optional(ReactiveTransientResolverProvider.class);
        builder.setUserIdGeneratorProvider(id != null ? id : new Ids(beans, ids));
        builder.setLogicalDeletedValueGeneratorProvider(deletion != null ? deletion : new Deleted(beans, deleted));
        builder.setTransientResolverProvider(resolver != null ? resolver : new Resolvers(beans, resolvers));
    }

    private abstract static class Strategies<T> implements ReactiveStrategyProvider<T> {
        private final Function<Class<? extends T>, T> byType;
        private final Function<String, T> named;

        Strategies(Function<Class<? extends T>, T> byType, Function<String, T> named) {
            this.byType = byType;
            this.named = named;
        }

        @Override
        public T get(Class<? extends T> type, ReactiveJSqlClient client) throws Exception {
            T bean = byType.apply(type);
            return bean != null ? bean : ReactiveStrategyProvider.super.get(type, client);
        }

        @Override
        public T get(String ref, ReactiveJSqlClient client) {
            return named.apply(ref);
        }
    }

    private static final class Ids extends Strategies<UserIdGenerator<?>> implements ReactiveUserIdGeneratorProvider {
        Ids(Lookup beans, Function<String, UserIdGenerator<?>> named) {
            super(type -> beans.strategy(UserIdGenerator.class, type), named);
        }
    }

    private static final class Deleted extends Strategies<LogicalDeletedValueGenerator<?>>
            implements ReactiveLogicalDeletedValueGeneratorProvider {
        Deleted(Lookup beans, Function<String, LogicalDeletedValueGenerator<?>> named) {
            super(type -> beans.strategy(LogicalDeletedValueGenerator.class, type), named);
        }
    }

    private static final class Resolvers extends Strategies<ReactiveTransientResolver<?, ?>>
            implements ReactiveTransientResolverProvider {
        Resolvers(Lookup beans, Function<String, ReactiveTransientResolver<?, ?>> named) {
            super(type -> beans.strategy(ReactiveTransientResolver.class, type), named);
        }
    }
}
