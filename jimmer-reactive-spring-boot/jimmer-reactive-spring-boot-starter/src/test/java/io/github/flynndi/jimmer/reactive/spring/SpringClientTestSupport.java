package io.github.flynndi.jimmer.reactive.spring;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;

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

    // The connection used after rollback must see the table created before the transaction.
    static String isolatedUserTable(AnnotationConfigApplicationContext context) {
        String table = "jr_user_" + UUID.randomUUID().toString().replace("-", "");
        context.registerBean(DatabaseNamingStrategy.class, () -> new DefaultDatabaseNamingStrategy(false) {
            @Override
            public String tableName(ImmutableType type) {
                return type.getJavaClass() == SysUser.class ? table : super.tableName(type);
            }
        });
        return table;
    }

    static void assertIdentityRollback(AnnotationConfigApplicationContext context, String table) {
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

    static ReactiveJSqlClientImplementor runtime(AnnotationConfigApplicationContext context) {
        return context.getBean(ReactorJSqlClient.class)
                .execute(client -> CompletableFuture.completedFuture((ReactiveJSqlClientImplementor) client)).block();
    }
}
