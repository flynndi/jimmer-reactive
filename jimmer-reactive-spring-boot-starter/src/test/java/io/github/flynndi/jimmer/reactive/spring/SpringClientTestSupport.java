package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.spring.autoconfigure.JimmerReactiveAutoConfiguration;
import io.r2dbc.spi.ConnectionFactory;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.LinkedHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

final class SpringClientTestSupport {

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

    static AnnotationConfigApplicationContext context(
            ConnectionFactory factory, Consumer<AnnotationConfigApplicationContext> beans, String... keyValuePairs
    ) {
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
}
