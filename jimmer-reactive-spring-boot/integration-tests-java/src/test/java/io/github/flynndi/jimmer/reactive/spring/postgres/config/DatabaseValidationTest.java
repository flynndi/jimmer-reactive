package io.github.flynndi.jimmer.reactive.spring.postgres.config;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.exception.DatabaseValidationException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringContextTestSupport;
import io.github.flynndi.jimmer.reactive.spring.SpringPostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.autoconfigure.JimmerReactiveAutoConfiguration;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import reactor.core.publisher.Mono;

class DatabaseValidationTest extends SpringPostgresTestSupport {

    private final AtomicInteger borrows = new AtomicInteger();
    private final AtomicInteger releases = new AtomicInteger();
    private ConnectionPool pool;

    @BeforeEach
    void createPool() {
        pool = new ConnectionPool(ConnectionPoolConfiguration.builder(factory)
                .initialSize(0).maxSize(1).maxAcquireTime(Duration.ofSeconds(5))
                .postAllocate(c -> Mono.fromRunnable(borrows::incrementAndGet))
                .preRelease(c -> Mono.fromRunnable(releases::incrementAndGet))
                .build());
    }

    @AfterEach
    void disposePool() {
        if (pool != null)
            await(pool.disposeLater());
    }

    @Test
    void defaultModeDoesNotBorrowEvenWhenTheTableIsMissing() {
        try (var ctx = start()) {
            assertNotNull(ctx.getBean(ReactorJSqlClient.class));
            assertEquals(0, borrows.get());
        }
    }

    @Test
    void unsupportedDialectHonorsValidationMode() {
        String dialect = MySqlDialect.class.getName();
        try (var ctx = start("dialect", dialect, "database-validation-mode", "none")) {
            assertNotNull(ctx.getBean(ReactorJSqlClient.class));
            assertEquals(0, borrows.get());
        }
        var logger = (Logger) LoggerFactory.getLogger(JimmerReactiveAutoConfiguration.class);
        var events = new ListAppender<ILoggingEvent>();
        events.start();
        logger.addAppender(events);
        try (var ctx = start("dialect", dialect, "database-validation-mode", "warning")) {
            assertNotNull(ctx.getBean(ReactorJSqlClient.class));
            assertTrue(events.list.stream().anyMatch(e -> e.getLevel() == Level.WARN &&
                    e.getFormattedMessage().contains("Database validation skipped") &&
                    e.getFormattedMessage().contains(dialect)));
        } finally {
            logger.detachAppender(events);
            events.stop();
        }
        var failure = assertThrows(BeansException.class,
                () -> start("dialect", dialect, "database-validation-mode", "error"));
        assertInstanceOf(UnsupportedOperationException.class, NestedExceptionUtils.getMostSpecificCause(failure));
        assertEquals(borrows.get(), releases.get());
    }

    @Test
    void unsupportedDialectRejectsCacheStartupBeforeBorrowing() {
        var cache = assertThrows(BeansException.class,
                () -> start("dialect", MySqlDialect.class.getName(), "transaction-cache.enabled", "true"));
        assertTrue(NestedExceptionUtils.getMostSpecificCause(cache).getMessage().contains("Transaction cache"));
        assertEquals(0, borrows.get());
        assertFalse(hasCacheLog());
    }

    @Test
    void strictValidationAcceptsMatchingSchemaAndReleasesTheLease() {
        await(db.sql("""
                create table sys_user(id bigint primary key, account text not null, email text not null,
                    area text not null, nick_name text not null, description text)
                """).then());
        try (var ctx = start("database-validation-mode", "error")) {
            assertEquals(1, borrows.get());
            assertEquals(1, releases.get());
            assertNull(await(ctx.getBean(ReactorJSqlClient.class).findById(SysUser.class, 1L)));
        }
    }

    @Test
    void warningCombinesDifferencesAndAllowsCacheInitializationOnTheOnlyConnection() {
        await(db.sql("create table sys_user(id bigint primary key)").then());
        var logger = (Logger) LoggerFactory.getLogger(JimmerReactiveAutoConfiguration.class);
        var events = new ListAppender<ILoggingEvent>();
        events.start();
        logger.addAppender(events);
        try (var ctx = start("database-validation-mode", "warning", "transaction-cache.enabled", "true")) {
            var warnings = events.list.stream().filter(e -> e.getLevel() == Level.WARN).toList();
            assertEquals(1, warnings.size());
            var message = warnings.getFirst().getFormattedMessage();
            assertTrue(message.contains("Missing column ACCOUNT"), message);
            assertTrue(message.contains("Missing column EMAIL"), message);
            assertTrue(hasCacheLog());
            assertTrue(releases.get() >= 2);
        } finally {
            logger.detachAppender(events);
            events.stop();
        }
    }

    @Test
    void strictValidationReturnsTheConnectionAndFailsBeforeCreatingTheCacheLog() {
        var failure = assertThrows(BeansException.class,
                () -> start("database-validation-mode", "error", "transaction-cache.enabled", "true"));
        var cause = assertInstanceOf(DatabaseValidationException.class, NestedExceptionUtils.getMostSpecificCause(failure));
        assertTrue(cause.getMessage().contains("Missing table SYS_USER"), cause::getMessage);
        assertEquals(1, borrows.get());
        assertEquals(1, releases.get());
        assertFalse(hasCacheLog());
    }

    private AnnotationConfigApplicationContext start(String... properties) {
        return SpringContextTestSupport.context(pool, ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            ctx.registerBean(R2dbcTransactionManager.class, () -> new R2dbcTransactionManager(pool));
            ctx.registerBean(ReactiveCacheInvalidator.class, () -> () -> completedFuture(null));
        }, properties);
    }

    private boolean hasCacheLog() {
        return await(db.sql("select to_regclass('" + ReactiveTransactionCacheOperator.TABLE_NAME +
                "') is not null").mapValue(Boolean.class).one());
    }
}
