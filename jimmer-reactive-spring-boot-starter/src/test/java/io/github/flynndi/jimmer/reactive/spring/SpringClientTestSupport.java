package io.github.flynndi.jimmer.reactive.spring;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

final class SpringClientTestSupport extends SpringContextTestSupport {

    static AnnotationConfigApplicationContext application(
            Consumer<AnnotationConfigApplicationContext> beans, String... properties
    ) {
        return context(new JimmerReactiveAutoConfigurationTest.Factory(), context -> {
            context.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            beans.accept(context);
        }, properties);
    }

    static ReactiveJSqlClientImplementor runtime(AnnotationConfigApplicationContext context) {
        return context.getBean(ReactorJSqlClient.class).execute(client ->
                CompletableFuture.completedFuture((ReactiveJSqlClientImplementor) client)).block();
    }
}
