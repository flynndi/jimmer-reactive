package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.BeanNotOfRequiredTypeException;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.di.ReactiveStrategyProviders;

final class JimmerProviderBeans implements ReactiveStrategyProviders.Lookup {

    private final SqlClientBeans beans;

    private JimmerProviderBeans(SqlClientBeans beans) {
        this.beans = beans;
    }

    static void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        ReactiveStrategyProviders.configure(builder, new JimmerProviderBeans(beans),
                ref -> beans.named(UserIdGenerator.class, ref),
                ref -> beans.named(LogicalDeletedValueGenerator.class, ref),
                ref -> beans.named(ReactiveTransientResolver.class, ref));
    }

    @Override
    public <T> @Nullable T optional(Class<T> type) {
        return beans.optional(type);
    }

    @Override
    public <T> @Nullable T strategy(Class<T> api, Class<? extends T> type) {
        try {
            var bean = beans.optional(type);
            if (bean != null)
                return bean;
        } catch (BeanNotOfRequiredTypeException ex) {
            // A lazy bean can be proxied between type prediction and instantiation.
            var bean = beans.named(api, ex.getBeanName());
            if (type.isAssignableFrom(AopUtils.getTargetClass(bean)))
                return bean;
            throw ex;
        }
        // A JDK proxy implements the strategy interface but cannot extend the annotated
        // class. Preserve advice instead of silently creating an unmanaged second instance.
        var proxies = beans.matching(api).stream().filter(AopUtils::isJdkDynamicProxy)
                .filter(candidate -> type.isAssignableFrom(AopUtils.getTargetClass(candidate))).toList();
        if (proxies.size() > 1) {
            throw new NoUniqueBeanDefinitionException(type, proxies.size(),
                    "Multiple proxies for Jimmer strategy " + type.getName() + ". Specify a bean reference.");
        }
        return proxies.isEmpty() ? null : proxies.getFirst();
    }
}
