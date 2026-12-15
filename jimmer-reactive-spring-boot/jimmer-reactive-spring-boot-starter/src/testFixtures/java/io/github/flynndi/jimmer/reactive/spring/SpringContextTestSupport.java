package io.github.flynndi.jimmer.reactive.spring;

import java.util.LinkedHashMap;
import java.util.function.Consumer;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import io.github.flynndi.jimmer.reactive.spring.autoconfigure.JimmerReactiveAutoConfiguration;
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
}
