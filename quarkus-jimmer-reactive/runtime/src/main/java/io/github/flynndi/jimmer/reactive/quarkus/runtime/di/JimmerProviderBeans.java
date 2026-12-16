package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import jakarta.enterprise.util.TypeLiteral;

import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.runtime.PropScalarProviderFactory;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.di.ReactiveStrategyProviders;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

public final class JimmerProviderBeans {

    private static final TypeLiteral<DraftPreProcessor<?>> PROCESSOR = new TypeLiteral<>() {
    };
    private static final TypeLiteral<DraftInterceptor<?, ?>> INTERCEPTOR = new TypeLiteral<>() {
    };
    private static final TypeLiteral<ReactiveExceptionTranslator<?>> TRANSLATOR = new TypeLiteral<>() {
    };

    private JimmerProviderBeans() {
    }

    public static void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        ReactiveStrategyProviders.configure(builder, beans::optional,
                ref -> beans.named(new TypeLiteral<UserIdGenerator<?>>() {
                }, ref),
                ref -> beans.named(new TypeLiteral<LogicalDeletedValueGenerator<?>>() {
                }, ref),
                ref -> beans.named(new TypeLiteral<ReactiveTransientResolver<?, ?>>() {
                }, ref));
        for (var scalar : beans.matching(ScalarProvider.class, new TypeLiteral<ScalarProvider<?, ?>>() {
        })) {
            builder.addScalarProvider(scalar);
        }
        beans.matching(PropScalarProviderFactory.class).forEach(builder::addPropScalarProviderFactory);
        builder.addDraftPreProcessors(beans.matching(DraftPreProcessor.class, PROCESSOR));
        builder.addDraftInterceptors(beans.matching(DraftInterceptor.class, INTERCEPTOR));
        builder.addExceptionTranslators(beans.matching(ReactiveExceptionTranslator.class, TRANSLATOR));
    }
}
