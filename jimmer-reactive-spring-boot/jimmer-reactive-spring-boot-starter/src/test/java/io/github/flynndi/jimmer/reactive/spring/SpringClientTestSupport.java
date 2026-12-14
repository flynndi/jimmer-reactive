package io.github.flynndi.jimmer.reactive.spring;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.r2dbc.spi.ConnectionFactory;

final class SpringClientTestSupport extends SpringContextTestSupport {

    record UserCache(TestCache cache) implements ReactiveCacheFactory {
        @Override
        public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
            return type.getJavaClass() == SysUser.class ? cache : null;
        }
    }

    static AnnotationConfigApplicationContext application(ConnectionFactory factory, String... properties) {
        return context(factory, c -> c.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class)), properties);
    }

    static AnnotationConfigApplicationContext application(
            Consumer<AnnotationConfigApplicationContext> beans, String... properties) {
        return context(new JimmerReactiveAutoConfigurationTest.Factory(), context -> {
            context.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            beans.accept(context);
        }, properties);
    }

    static ReactiveJSqlClientImplementor runtime(AnnotationConfigApplicationContext context) {
        return context.getBean(ReactorJSqlClient.class)
                .execute(client -> CompletableFuture.completedFuture((ReactiveJSqlClientImplementor) client)).block();
    }
}
