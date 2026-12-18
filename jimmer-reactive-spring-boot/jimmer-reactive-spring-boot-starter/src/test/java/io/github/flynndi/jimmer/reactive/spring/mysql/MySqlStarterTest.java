package io.github.flynndi.jimmer.reactive.spring.mysql;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.exception.DatabaseValidationException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.BeansException;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.cache.ReactorCacheFlusher;
import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Mono;

class MySqlStarterTest {

    private static final String URL = "r2dbc:" + NativeDatabases.MYSQL;
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() {
        SpringClientTestSupport.assertTransactionCache(NativeDatabases.MYSQL);
    }

    @Test
    void bootResolvesNamedParametersAndJimmerWithoutPostgres() {
        for (String type : List.of("io.r2dbc.postgresql.PostgresqlConnectionFactory", "org.postgresql.Driver",
                "com.fasterxml.jackson.databind.ObjectMapper", "tools.jackson.databind.json.JsonMapper")) {
            assertThrows(ClassNotFoundException.class, () -> Class.forName(type, false, getClass().getClassLoader()), type);
        }
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", URL, "spring.r2dbc.pool.enabled", false))) {
            context.refresh();
            var factory = context.getBean(ConnectionFactory.class);
            assertFalse(factory instanceof ConnectionPool);
            var database = context.getBean(DatabaseClient.class);
            assertSame(factory, database.getConnectionFactory());
            assertSame(factory, context.getBean(R2dbcTransactionManager.class).getConnectionFactory());
            assertEquals(MySqlDialect.class, SpringClientTestSupport.runtime(context).getDialect().getClass());
            assertEquals("mysql", database.sql("select :value").bind("value", "mysql")
                    .mapValue(String.class).one().block(TIMEOUT));
        }
    }

    @Test
    void cachedReadUsesTheSubscribersConnectionAndBypassesCacheInsideTheTransaction() {
        // A session-local table makes an accidental second connection observable.
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", URL, "spring.r2dbc.pool.initial-size", 0, "spring.r2dbc.pool.max-size", 1))) {
            var cache = new TestCache();
            context.registerBean(ReactiveCacheFactory.class, () -> new SpringClientTestSupport.UserCache(cache));
            context.refresh();
            assertInstanceOf(ConnectionPool.class, context.getBean(ConnectionFactory.class));
            var db = context.getBean(DatabaseClient.class);
            var client = context.getBean(ReactorJSqlClient.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var fields = SysUserFetcher.$.account();
            var read = client.findOneById(fields, 1L).map(SysUser::account);
            db.sql("create temporary table SYS_USER(ID bigint primary key, ACCOUNT varchar(32))").then()
                    .then(db.sql("insert into SYS_USER values (1, 'initial')").then()).block(TIMEOUT);
            assertEquals("initial", read.block(TIMEOUT));
            assertEquals(1, cache.writes);

            db.sql("update SYS_USER set ACCOUNT = 'current'").then().block(TIMEOUT);
            assertEquals("initial", read.block(TIMEOUT));
            var explicit = db.inConnection(raw -> client.withConnection(new R2dbcReactiveConnection(raw),
                    bound -> bound.findOneById(fields, 1L).map(SysUser::account)));
            assertEquals("current", explicit.block(TIMEOUT));
            var transactional = tx.execute(status -> {
                status.setRollbackOnly();
                return db.sql("update SYS_USER set ACCOUNT = 'pending'").then().then(read);
            });
            assertEquals("pending", transactional.single().block(TIMEOUT));
            assertEquals("current", explicit.block(TIMEOUT));
            assertEquals(2, cache.reads);
            assertEquals(1, cache.writes);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void databaseClientSeesJimmerWritesBeforeCommitOrRollback(boolean declarative) {
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", URL, "spring.r2dbc.pool.enabled", false,
                "jimmer.reactive.mutation-transaction-required", true,
                "jimmer.reactive.transaction-cache.enabled", true,
                "jimmer.reactive.transaction-cache.flush-interval", "1h"))) {
            String table = SpringClientTestSupport.isolatedUserTable(context);
            context.registerBean(ReactiveCacheInvalidator.class, () -> () -> CompletableFuture.completedFuture(null));
            context.register(Writer.class);
            context.refresh();
            assertFalse(context.getBean(ConnectionFactory.class) instanceof ConnectionPool);
            var strategy = SpringClientTestSupport.runtime(context).getMetadataStrategy();
            assertEquals(table, ImmutableType.get(SysUser.class).getTableName(strategy));
            var db = context.getBean(DatabaseClient.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var writer = new Writer(context.getBean(ReactorJSqlClient.class), db);
            var proxy = context.getBean(Writer.class);
            var count = db.sql("select count(*) from " + table).mapValue(Long.class).one();

            db.sql("create table " + table + "(ID bigint auto_increment primary key, " +
                    "ACCOUNT varchar(32) unique, DESCRIPTION varchar(32)) engine=InnoDB").then().block(TIMEOUT);
            try {
                var rollback = new IllegalStateException("rollback");
                var failing = declarative ? proxy.write(table, rollback) : tx.transactional(writer.write(table, rollback));
                assertSame(rollback, assertThrows(IllegalStateException.class, () -> failing.block(TIMEOUT)));
                assertEquals(0L, count.block(TIMEOUT));

                var log = context.getBean(ReactorCacheFlusher.class);
                assertEquals(0, log.flush().block(TIMEOUT));
                var success = declarative ? proxy.write(table, null) : tx.transactional(writer.write(table, null));
                assertEquals("pending", success.block(TIMEOUT));
                assertEquals(1, log.flush().block(TIMEOUT));
                assertEquals(1L, count.block(TIMEOUT));
            } finally {
                db.sql("drop table " + table).then().block(TIMEOUT);
            }
        }
    }

    static class Writer {
        private final ReactorJSqlClient sql;
        private final DatabaseClient db;

        Writer(ReactorJSqlClient sql, DatabaseClient db) {
            this.sql = sql;
            this.db = db;
        }

        @Transactional
        public Mono<String> write(String table, RuntimeException rollback) {
            var user = SysUserDraft.$.produce(d -> d.setAccount("pending"));
            return sql.save(user, INSERT_ONLY, APPEND)
                    .flatMap(saved -> db.sql("select ACCOUNT from " + table + " where ID = :id")
                            .bind("id", saved.getModifiedEntity().id()).mapValue(String.class).one())
                    .doOnNext(account -> {
                        assertEquals("pending", account);
                        if (rollback != null) {
                            throw rollback;
                        }
                    });
        }
    }

    @Test
    void validatesInferredDialectAndRejectsMismatchedCacheBeforeBorrowing() {
        var borrows = new AtomicInteger();
        var pool = new ConnectionPool(ConnectionPoolConfiguration.builder(ConnectionFactories.get(URL))
                .initialSize(0).maxSize(1).postAllocate(c -> Mono.fromRunnable(borrows::incrementAndGet)).build());
        try {
            var cache = assertThrows(BeansException.class, () -> SpringClientTestSupport.application(pool,
                    "dialect", org.babyfish.jimmer.sql.dialect.PostgresDialect.class.getName(),
                    "transaction-cache.enabled", "true"));
            assertTrue(NestedExceptionUtils.getMostSpecificCause(cache).getMessage().contains("Transaction cache"));
            assertEquals(0, borrows.get());
            String missing = "jr_missing_" + UUID.randomUUID().toString().substring(0, 8);
            var validation = assertThrows(BeansException.class, () -> SpringClientTestSupport.application(pool,
                    "default-schema", missing, "database-validation-mode", "error"));
            var cause = assertInstanceOf(DatabaseValidationException.class,
                    NestedExceptionUtils.getMostSpecificCause(validation));
            assertTrue(cause.getMessage().contains("Missing table " + missing + ".SYS_USER"), cause::getMessage);
            try (var ctx = SpringClientTestSupport.application(pool,
                    "default-schema", missing, "database-validation-mode", "warning")) {
                assertNotNull(ctx.getBean(ReactorJSqlClient.class));
            }
            assertEquals(2, borrows.get());
        } finally {
            pool.disposeLater().block(TIMEOUT);
        }
    }
}
