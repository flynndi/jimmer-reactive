package io.github.flynndi.jimmer.reactive.spring;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Mono;

@Tag("mysql")
class MySqlStarterTest {

    private static final String URL = "r2dbc:" + NativeDatabases.MYSQL;
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    @Test
    void bootResolvesNamedParametersAndJimmerWithoutPostgres() {
        for (String type : List.of("io.r2dbc.postgresql.PostgresqlConnectionFactory", "org.postgresql.Driver",
                "com.fasterxml.jackson.databind.ObjectMapper", "tools.jackson.databind.json.JsonMapper")) {
            assertThrows(ClassNotFoundException.class, () -> Class.forName(type, false, getClass().getClassLoader()), type);
        }
        try (var context = R2dbcStarterTest.application(Map.of(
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
        try (var context = R2dbcStarterTest.application(Map.of(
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

    @Test
    void inferredDialectGuardsValidationAndCacheLogInitialization() {
        var borrows = new AtomicInteger();
        var pool = new ConnectionPool(ConnectionPoolConfiguration.builder(ConnectionFactories.get(URL))
                .initialSize(0).maxSize(1).postAllocate(c -> Mono.fromRunnable(borrows::incrementAndGet)).build());
        try {
            var cache = assertThrows(BeansException.class, () -> SpringClientTestSupport.application(pool,
                    "transaction-cache.enabled", "true"));
            assertTrue(NestedExceptionUtils.getMostSpecificCause(cache).getMessage().contains("Transaction cache"));
            assertEquals(0, borrows.get());
            var validation = assertThrows(BeansException.class, () -> SpringClientTestSupport.application(pool,
                    "database-validation-mode", "error"));
            var cause = assertInstanceOf(UnsupportedOperationException.class,
                    NestedExceptionUtils.getMostSpecificCause(validation));
            assertTrue(cause.getMessage().contains(MySqlDialect.class.getName()));
            try (var ctx = SpringClientTestSupport.application(pool,
                    "database-validation-mode", "warning")) {
                assertNotNull(ctx.getBean(ReactorJSqlClient.class));
            }
            assertEquals(2, borrows.get());
        } finally {
            pool.disposeLater().block(TIMEOUT);
        }
    }
}
