package io.github.flynndi.jimmer.reactive.spring;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.json.Medicine;
import org.babyfish.jimmer.sql.model.json.MedicineProps;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.spring.cache.ReactorCacheFlusher;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.r2dbc.spi.ConnectionFactory;

public final class SpringClientTestSupport extends SpringContextTestSupport {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    public static class Application {
        // The shared model JAR contains several independent applications.
        @Bean
        EntityManager entityManager() {
            return new EntityManager(SysUser.class, TreeNode.class);
        }
    }

    public static AnnotationConfigApplicationContext application(Map<String, Object> properties) {
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties));
        context.register(Application.class);
        return context;
    }

    public static AnnotationConfigApplicationContext start(String uri) {
        var context = application(Map.of("spring.r2dbc.url", "r2dbc:" + uri, "spring.sql.init.mode", "never"));
        context.refresh();
        return context;
    }

    public record UserCache(TestCache cache) implements ReactiveCacheFactory {
        @Override
        public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
            return type.getJavaClass() == SysUser.class ? cache : null;
        }
    }

    public static AnnotationConfigApplicationContext application(ConnectionFactory factory, String... properties) {
        return context(factory, c -> c.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class)), properties);
    }

    static AnnotationConfigApplicationContext application(
            Consumer<AnnotationConfigApplicationContext> beans, String... properties) {
        return context(new ProbeConnectionFactory(), context -> {
            context.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            beans.accept(context);
        }, properties);
    }

    public static <T> void assertJsonModule(Class<T> moduleType, T supplied) {
        try (var ctx = application(new ProbeConnectionFactory())) {
            assertEquals(1, ctx.getBeansOfType(moduleType).size());
        }
        try (var ctx = application(beans -> beans.registerBean("applicationModule", moduleType, () -> supplied))) {
            assertSame(supplied, ctx.getBean(moduleType));
        }
    }

    public static <T> void assertJsonMapping(Class<T> mapperType, T mapper, String key) throws Exception {
        var factory = new ProbeConnectionFactory("H2");
        try (var ctx = context(factory, beans -> {
            beans.registerBean(EntityManager.class, () -> new EntityManager(Medicine.class));
            beans.registerBean(mapperType, () -> mapper);
        })) {
            ScalarProvider<List<Medicine.Tag>, String> provider = runtime(ctx).getScalarProvider(MedicineProps.TAGS.unwrap());
            var tags = List.of(new Medicine.Tag("Jimmer", "test"));
            var json = provider.toSql(tags);
            assertTrue(json.contains("\"" + key + "\""), json);
            assertEquals(tags, provider.toScalar(json));
            assertEquals(0, factory.borrows);
        }
    }

    // The connection used after rollback must see the table created before the transaction.
    public static String isolatedUserTable(AnnotationConfigApplicationContext context) {
        String table = "jr_user_" + UUID.randomUUID().toString().replace("-", "");
        context.registerBean(DatabaseNamingStrategy.class, () -> new DefaultDatabaseNamingStrategy(false) {
            @Override
            public String tableName(ImmutableType type) {
                return type.getJavaClass() == SysUser.class ? table : super.tableName(type);
            }
        });
        return table;
    }

    public static void assertIdentityRollback(AnnotationConfigApplicationContext context, String table) {
        var db = context.getBean(DatabaseClient.class);
        var client = context.getBean(ReactorJSqlClient.class);
        var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
        var user = SysUserDraft.$.produce(d -> d.setAccount("待回滚"));
        var read = tx.execute(status -> {
            status.setRollbackOnly();
            return client.save(user, INSERT_ONLY, APPEND).flatMap(saved -> {
                long id = saved.getModifiedEntity().id();
                assertEquals(41L, id);
                var t = SysUserTable.$;
                return client.createQuery(t).where(t.id().eq(id)).select(t.account()).fetchOne()
                        .doOnNext(account -> assertEquals(user.account(), account))
                        .then(db.sql("select ACCOUNT from " + table + " where ID = :id")
                                .bind("id", id).mapValue(String.class).one());
            });
        }).single();
        var timeout = Duration.ofSeconds(15);
        assertEquals(user.account(), read.block(timeout));
        assertEquals(0L, db.sql("select count(*) from " + table).mapValue(Long.class).one().block(timeout));
    }

    public static void assertTransactionCache(String uri) {
        var timeout = Duration.ofSeconds(15);
        var deliveries = new AtomicInteger();
        // Pooling also keeps H2 alive between the startup DDL and the first business transaction.
        try (var context = application(Map.of(
                "spring.r2dbc.url", "r2dbc:" + uri, "spring.r2dbc.pool.initial-size", 0, "spring.r2dbc.pool.max-size", 1,
                "jimmer.reactive.transaction-cache.enabled", true,
                "jimmer.reactive.transaction-cache.flush-interval", "1h"))) {
            String table = isolatedUserTable(context);
            context.registerBean(ReactiveCacheInvalidator.class, () -> () -> {
                deliveries.incrementAndGet();
                return CompletableFuture.completedFuture(null);
            });
            context.refresh();
            var db = context.getBean(DatabaseClient.class);
            var client = context.getBean(ReactorJSqlClient.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var flusher = context.getBean(ReactorCacheFlusher.class);
            var rows = db.sql("select count(*) from " + table).mapValue(Long.class).one();
            var pending = db.sql("select count(*) from " + ReactiveTransactionCacheOperator.TABLE_NAME +
                    " where data_source = :source").bind("source", ReactiveCaches.DEFAULT_DATA_SOURCE)
                    .mapValue(Long.class).one();
            assertEquals(0L, pending.block(timeout));
            db.sql("create table " + table + " (ID integer primary key, ACCOUNT varchar(32) not null, " +
                    "DESCRIPTION varchar(32))").then().block(timeout);
            try {
                var user = SysUserDraft.$.produce(d -> d.setId(41L).setAccount("spring"));
                var write = client.save(user, INSERT_ONLY, APPEND).then(pending);
                assertEquals(1L, tx.execute(status -> {
                    status.setRollbackOnly();
                    return write;
                }).single().block(timeout));
                assertEquals(0L, rows.block(timeout));
                assertEquals(0L, pending.block(timeout));

                assertEquals(1L, tx.transactional(write).block(timeout));
                assertEquals(1L, rows.block(timeout));
                assertEquals(1L, pending.block(timeout));
                assertEquals(0, deliveries.get());
                assertEquals(1, flusher.flush().block(timeout));
                assertEquals(0L, pending.block(timeout));
                assertEquals(0, flusher.flush().block(timeout));
                assertEquals(1, deliveries.get());
            } finally {
                db.sql("drop table " + table).then().block(timeout);
            }
        }
    }

    public static ReactiveJSqlClientImplementor runtime(AnnotationConfigApplicationContext context) {
        return context.getBean(ReactorJSqlClient.class)
                .execute(client -> CompletableFuture.completedFuture((ReactiveJSqlClientImplementor) client)).block();
    }
}
