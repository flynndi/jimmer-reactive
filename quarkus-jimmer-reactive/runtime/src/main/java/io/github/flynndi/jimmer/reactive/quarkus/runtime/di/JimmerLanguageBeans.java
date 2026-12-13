package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import java.util.Objects;

import jakarta.enterprise.util.TypeLiteral;

import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.kt.filter.KFilter;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinFilters;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;

/** The deployment processor registers only the selected language. */
public abstract class JimmerLanguageBeans {

    public final void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        var aop = Objects.requireNonNullElse(beans.optional(AopProxyProvider.class), QuarkusAopProxyProvider.INSTANCE);
        builder.setAopProxyProvider(aop);
        addExtensions(beans, builder, aop);
    }

    abstract void addExtensions(SqlClientBeans beans, ReactiveJSqlClient.Builder builder, AopProxyProvider aop);

    public static final class JavaExtensions extends JimmerLanguageBeans {
        private static final TypeLiteral<Filter<?>> FILTER = new TypeLiteral<>() {
        };

        @Override
        void addExtensions(SqlClientBeans beans, ReactiveJSqlClient.Builder builder, AopProxyProvider aop) {
            builder.addFilters(beans.matching(Filter.class, FILTER));
            builder.addCustomizers(beans.matching(ReactiveCustomizer.class));
            builder.addInitializers(beans.matching(ReactiveInitializer.class));
        }
    }

    public static final class KotlinExtensions extends JimmerLanguageBeans {
        private static final TypeLiteral<KFilter<?>> FILTER = new TypeLiteral<>() {
        };

        @Override
        void addExtensions(SqlClientBeans beans, ReactiveJSqlClient.Builder builder, AopProxyProvider aop) {
            builder.addFilters(beans.matching(KFilter.class, FILTER).stream()
                    .map(filter -> KotlinFilters.toJavaFilter(filter, aop))
                    .toList());
            for (var customizer : beans.matching(MutinyKCustomizer.class)) {
                builder.addCustomizers(customizer::customize);
            }
        }
    }
}
