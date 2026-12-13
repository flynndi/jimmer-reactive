package io.github.flynndi.jimmer.reactive.spring;

import static io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport.application;
import static io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport.runtime;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.Ordered;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;
import io.github.flynndi.jimmer.reactive.spring.autoconfigure.JimmerReactiveAutoConfiguration;
import io.github.flynndi.jimmer.reactive.spring.cache.ReactorCacheFlusher;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import reactor.core.publisher.Mono;

class ClientLifecycleTest {

    private final List<String> order = new ArrayList<>();

    private class Callback implements ReactiveCustomizer, ReactiveInitializer, Ordered {
        private final int index;

        Callback(int index) {
            this.index = index;
        }

        @Override
        public int getOrder() {
            return index;
        }

        @Override
        public void customize(ReactiveJSqlClient.Builder builder) {
            order.add("configure-" + index);
            builder.setDefaultBatchSize(index);
        }

        @Override
        public void initialize(ReactiveJSqlClient client) {
            order.add("init-" + index);
            assertEquals(2, ((ReactiveJSqlClientImplementor) client).getDefaultBatchSize());
        }
    }

    @Test
    void ordersParentAndChildBeansAndIgnoresAliasesAndShadowedDefinitions() {
        var dialect = new PostgresDialect();
        try (var parent = new AnnotationConfigApplicationContext()) {
            parent.registerBean(Dialect.class, () -> dialect);
            parent.registerBean("second", Callback.class, () -> new Callback(2));
            parent.registerBean("first", Callback.class, () -> new Callback(3));
            parent.refresh();
            try (var context = application(c -> {
                c.setParent(parent);
                c.registerBean("first", Callback.class, () -> new Callback(1));
                c.registerAlias("first", "alias");
            }, "default-batch-size", "10")) {
                assertSame(dialect, runtime(context).getDialect());
                assertEquals(List.of("configure-1", "configure-2", "init-1", "init-2"), order);
            }
        }
    }

    @Test
    void transactionCacheRequiresOptInAndReusesTheApplicationOperator() {
        var operator = new ReactiveTransactionCacheOperator(null, 8, () -> CompletableFuture.completedFuture(null));
        for (var enabled : new boolean[] { false, true }) {
            try (var ctx = application(c -> c.registerBean(ReactiveTransactionCacheOperator.class, () -> operator),
                    "transaction-cache.enabled", Boolean.toString(enabled))) {
                assertSame(enabled ? operator : null, runtime(ctx).getTransactionCacheOperator());
                assertTrue(ctx.getBeansOfType(ReactorCacheFlusher.class).isEmpty());
            }
        }
    }

    @Test
    void autoConsumptionRequiresAnInvalidationTargetBeforeBorrowing() {
        var failure = assertThrows(BeansException.class, () -> application(c -> c.registerBean(R2dbcTransactionManager.class,
                () -> new R2dbcTransactionManager(c.getBean(ConnectionFactory.class))),
                "transaction-cache.enabled", "true"));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(failure).getMessage().contains("ReactiveCacheInvalidator"));
    }

    @Test
    void failedInitializationDoesNotAcquireOrCloseTheApplicationPool() {
        class Pool implements ConnectionFactory, AutoCloseable {
            boolean acquired, closed;

            @Override
            public Mono<Connection> create() {
                acquired = true;
                return Mono.empty();
            }

            @Override
            public ConnectionFactoryMetadata getMetadata() {
                return () -> "PostgreSQL";
            }

            @Override
            public void close() {
                closed = true;
            }
        }
        var pool = new Pool();
        var failure = new IllegalStateException("initialization failed");
        // Keep the application pool in a live parent. Spring destroys beans owned by a failed child.
        try (var owner = new AnnotationConfigApplicationContext();
                var child = new AnnotationConfigApplicationContext()) {
            owner.registerBean(ConnectionFactory.class, () -> pool);
            owner.refresh();
            child.setParent(owner);
            child.register(JimmerReactiveAutoConfiguration.class);
            child.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            child.registerBean(ReactiveInitializer.class, () -> client -> {
                throw failure;
            });
            var thrown = assertThrows(BeansException.class, child::refresh);
            assertSame(failure, NestedExceptionUtils.getMostSpecificCause(thrown));
            assertFalse(pool.acquired);
            assertFalse(pool.closed);
        }
        assertTrue(pool.closed);
    }
}
