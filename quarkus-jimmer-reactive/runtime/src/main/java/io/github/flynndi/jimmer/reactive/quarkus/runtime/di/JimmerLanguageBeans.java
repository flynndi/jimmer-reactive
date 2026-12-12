package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyKCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;
import jakarta.enterprise.util.TypeLiteral;
import org.babyfish.jimmer.lang.Generics;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.impl.FilterWrapper;
import org.babyfish.jimmer.sql.kt.filter.KAssociationIntegrityAssuranceFilter;
import org.babyfish.jimmer.sql.kt.filter.KCacheableFilter;
import org.babyfish.jimmer.sql.kt.filter.KFilter;
import org.babyfish.jimmer.sql.kt.filter.KShardingFilter;
import org.babyfish.jimmer.sql.kt.filter.KFilterArgs;
import org.babyfish.jimmer.sql.kt.filter.impl.JavaFiltersKt;

import java.util.Objects;

/** The deployment processor registers only the selected language. */
public abstract class JimmerLanguageBeans {

    public final void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        var aop = Objects.requireNonNullElse(beans.optional(AopProxyProvider.class), QuarkusAopProxyProvider.INSTANCE);
        builder.setAopProxyProvider(aop);
        addExtensions(beans, builder, aop);
    }

    abstract void addExtensions(SqlClientBeans beans, ReactiveJSqlClient.Builder builder, AopProxyProvider aop);

    public static final class JavaExtensions extends JimmerLanguageBeans {
        private static final TypeLiteral<Filter<?>> FILTER = new TypeLiteral<>() {};

        @Override
        void addExtensions(SqlClientBeans beans, ReactiveJSqlClient.Builder builder, AopProxyProvider aop) {
            builder.addFilters(beans.matching(Filter.class, FILTER));
            builder.addCustomizers(beans.matching(ReactiveCustomizer.class));
            builder.addInitializers(beans.matching(ReactiveInitializer.class));
        }
    }

    public static final class KotlinExtensions extends JimmerLanguageBeans {
        private static final TypeLiteral<KFilter<?>> FILTER = new TypeLiteral<>() {};

        @Override
        void addExtensions(SqlClientBeans beans, ReactiveJSqlClient.Builder builder, AopProxyProvider aop) {
            builder.addFilters(beans.matching(KFilter.class, FILTER).stream()
                    .map(filter -> JavaFiltersKt.toJavaFilter(withMetadata(filter, aop)))
                    .toList());
            for (var customizer : beans.matching(MutinyKCustomizer.class)) {
                builder.addCustomizers(customizer::customize);
            }
        }

        // CDI can erase the entity argument on a producer's KFilter<E> proxy. Keep invoking the
        // proxy and let Jimmer do the conversion, including all specialized filter interfaces.
        private static KFilter<?> withMetadata(KFilter<?> filter, AopProxyProvider aop) {
            if (filter instanceof FilterWrapper || filter instanceof KCacheableFilter<?> ||
                    filter instanceof KShardingFilter<?> || filter instanceof KAssociationIntegrityAssuranceFilter<?> ||
                    Generics.getTypeArguments(filter.getClass(), KFilter.class)[0] instanceof Class<?>) {
                return filter;
            }
            var type = aop.getTargetClass(filter);
            if (type != null && Generics.getTypeArguments(type, KFilter.class)[0] instanceof Class<?> entity) {
                return new TypedFilter<>(filter, type, ImmutableType.get(entity));
            }
            return filter;
        }

        private record TypedFilter<E>(
                KFilter<E> delegate, Class<?> type, ImmutableType entity
        ) implements KFilter<E>, FilterWrapper {
            @Override public Class<?> getFilterType() { return type; }
            @Override public ImmutableType getImmutableType() { return entity; }

            @Override
            public void filter(KFilterArgs<E> args) {
                delegate.filter(args);
            }
        }
    }
}
