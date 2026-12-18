package io.github.flynndi.jimmer.reactive.spring;

import java.util.LinkedHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.spring.autoconfigure.JimmerReactiveAutoConfiguration;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.r2dbc.spi.ConnectionFactory;

public class SpringContextTestSupport {

    public static AnnotationConfigApplicationContext context(
            ConnectionFactory factory, Consumer<AnnotationConfigApplicationContext> beans, String... keyValuePairs) {
        var context = new AnnotationConfigApplicationContext();
        var options = new LinkedHashMap<String, Object>();
        for (int i = 0; i < keyValuePairs.length; i += 2) {
            options.put("jimmer.reactive." + keyValuePairs[i], keyValuePairs[i + 1]);
        }
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", options));
        context.registerBean(ConnectionFactory.class, () -> factory);
        context.register(JimmerReactiveAutoConfiguration.class);
        try {
            beans.accept(context);
            context.refresh();
            return context;
        } catch (RuntimeException | Error ex) {
            context.close();
            throw ex;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    public static class Application {
        // The shared model JAR contains several independent applications.
        @Bean
        EntityManager entityManager() {
            return new EntityManager(SysUser.class, TreeNode.class);
        }
    }

    public record UserCache(TestCache cache) implements ReactiveCacheFactory {
        @Override
        public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
            return type.getJavaClass() == SysUser.class ? cache : null;
        }
    }

    public static ReactiveJSqlClientImplementor runtime(AnnotationConfigApplicationContext context) {
        return context.getBean(ReactorJSqlClient.class)
                .execute(client -> CompletableFuture.completedFuture((ReactiveJSqlClientImplementor) client)).block();
    }
}
