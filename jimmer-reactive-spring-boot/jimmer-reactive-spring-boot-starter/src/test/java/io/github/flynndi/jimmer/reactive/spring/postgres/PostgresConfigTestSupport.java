package io.github.flynndi.jimmer.reactive.spring.postgres;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport;

abstract class PostgresConfigTestSupport extends PostgresTestSupport {

    final List<String> statements = new ArrayList<>();

    AnnotationConfigApplicationContext application(Class<?>[] entities, String... properties) {
        return SpringClientTestSupport.context(factory, context -> {
            context.registerBean(EntityManager.class, () -> new EntityManager(entities));
            context.registerBean(ReactiveExecutor.class, () -> new ReactiveExecutor() {
                @Override
                public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String sql, List<Object> args) {
                    statements.add(sql);
                    return DEFAULT.select(c, sql, args);
                }

                @Override
                public CompletionStage<Integer> update(ReactiveConnection c, String sql, List<Object> args) {
                    statements.add(sql);
                    return DEFAULT.update(c, sql, args);
                }
            });
        }, properties);
    }
}
