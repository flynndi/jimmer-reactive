package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;

import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.beans.factory.config.EmbeddedValueResolver;

/** Let Spring select candidates, including primary beans and beans in the parent context. */
final class SqlClientBeans {

    private final ConfigurableListableBeanFactory factory;

    SqlClientBeans(ConfigurableListableBeanFactory factory) {
        this.factory = factory;
    }

    ClassLoader classLoader() {
        return factory.getBeanClassLoader();
    }

    <T> @Nullable T optional(Class<T> type) {
        return factory.getBeanProvider(type).getIfAvailable();
    }

    <T> T named(Class<T> type, String ref) {
        return factory.getBean(ref, type);
    }

    <T> List<T> matching(Class<T> type) {
        var seen = Collections.newSetFromMap(new IdentityHashMap<T, Boolean>());
        return factory.getBeanProvider(type).orderedStream().filter(seen::add).toList();
    }

    MetaStringResolver metaStringResolver() {
        var resolver = optional(MetaStringResolver.class);
        return resolver != null ? resolver : new EmbeddedValueResolver(factory)::resolveStringValue;
    }
}
