package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.di.ReactiveLogicalDeletedValueGeneratorProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveStrategyProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import jakarta.enterprise.util.TypeLiteral;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;

public final class JimmerProviderBeans {

    private static final TypeLiteral<DraftPreProcessor<?>> PROCESSOR = new TypeLiteral<>() {};
    private static final TypeLiteral<DraftInterceptor<?, ?>> INTERCEPTOR = new TypeLiteral<>() {};
    private static final TypeLiteral<ReactiveExceptionTranslator<?>> TRANSLATOR = new TypeLiteral<>() {};

    private JimmerProviderBeans() {}

    public static void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        var id = beans.optional(ReactiveUserIdGeneratorProvider.class);
        var deleted = beans.optional(ReactiveLogicalDeletedValueGeneratorProvider.class);
        var resolver = beans.optional(ReactiveTransientResolverProvider.class);
        builder.setUserIdGeneratorProvider(id != null ? id : new Ids(beans));
        builder.setLogicalDeletedValueGeneratorProvider(deleted != null ? deleted : new Deleted(beans));
        builder.setTransientResolverProvider(resolver != null ? resolver : new Resolvers(beans));
        for (var scalar : beans.matching(ScalarProvider.class, new TypeLiteral<ScalarProvider<?, ?>>() {})) {
            builder.addScalarProvider(scalar);
        }
        builder.addDraftPreProcessors(beans.matching(DraftPreProcessor.class, PROCESSOR));
        builder.addDraftInterceptors(beans.matching(DraftInterceptor.class, INTERCEPTOR));
        builder.addExceptionTranslators(beans.matching(ReactiveExceptionTranslator.class, TRANSLATOR));
    }

    private abstract static class Strategies<T> implements ReactiveStrategyProvider<T> {
        private final SqlClientBeans beans;
        private final TypeLiteral<T> type;

        Strategies(SqlClientBeans beans, TypeLiteral<T> type) {
            this.beans = beans;
            this.type = type;
        }

        @Override
        public T get(Class<? extends T> type, ReactiveJSqlClient client) throws Exception {
            T bean = beans.optional(type);
            return bean != null ? bean : ReactiveStrategyProvider.super.get(type, client);
        }

        @Override
        public T get(String ref, ReactiveJSqlClient client) {
            return beans.named(type, ref);
        }
    }

    private static final class Ids extends Strategies<UserIdGenerator<?>> implements ReactiveUserIdGeneratorProvider {
        Ids(SqlClientBeans beans) { super(beans, new TypeLiteral<>() {}); }
    }

    private static final class Deleted extends Strategies<LogicalDeletedValueGenerator<?>> implements ReactiveLogicalDeletedValueGeneratorProvider {
        Deleted(SqlClientBeans beans) { super(beans, new TypeLiteral<>() {}); }
    }

    private static final class Resolvers extends Strategies<ReactiveTransientResolver<?, ?>> implements ReactiveTransientResolverProvider {
        Resolvers(SqlClientBeans beans) { super(beans, new TypeLiteral<>() {}); }
    }
}
