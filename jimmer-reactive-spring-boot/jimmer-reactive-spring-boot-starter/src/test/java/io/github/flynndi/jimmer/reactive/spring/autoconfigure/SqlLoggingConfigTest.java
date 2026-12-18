package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.application;
import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.runtime;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.support.RecordingConnection;
import io.r2dbc.spi.Parameter;

class SqlLoggingConfigTest {

    @Test
    void applicationFormatterTakesPrecedence() {
        var formatter = SqlFormatter.pretty("  ", 3, 200);
        try (var ctx = application(c -> c.registerBean(SqlFormatter.class, () -> formatter),
                "pretty-sql", "true", "inline-sql-variables", "true")) {
            assertSame(formatter, runtime(ctx).getSqlFormatter());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void logsTheCallerWithoutChangingParameters(boolean logging) {
        var logger = (Logger) LoggerFactory.getLogger(ReactiveExecutor.class);
        var events = new ListAppender<ILoggingEvent>();
        var calls = new AtomicInteger();
        ReactiveExecutor executor = (connection, sql, args) -> {
            calls.incrementAndGet();
            assertTrue(sql.contains("?"));
            assertFalse(sql.contains("O'Brien"));
            var param = assertInstanceOf(Parameter.class, args.getFirst());
            assertEquals(Long.class, param.getType().getJavaType());
            assertNull(param.getValue());
            assertEquals("O'Brien", args.getLast());
            return ReactiveExecutor.DEFAULT.select(connection, sql, args);
        };
        events.start();
        logger.addAppender(events);
        try (var ctx = application(c -> c.registerBean(ReactiveExecutor.class, () -> executor),
                "show-sql", Boolean.toString(logging), "pretty-sql", "true", "inline-sql-variables", "true",
                "executor-context-prefixes", getClass().getName())) {
            var client = ctx.getBean(ReactorJSqlClient.class);
            var table = SysUserTable.$;
            var type = Expression.string().sql("pg_typeof(%v)::text", a -> a.value(new DbLiteral.DbNull(Long.class)));
            var connection = new RecordingConnection();
            connection.reply("bigint");
            var result = client.withConnection(connection, bound -> bound.createQuery(table)
                    .where(table.account().eq("O'Brien")).select(type).execute());
            assertEquals(0, calls.get());
            assertEquals(List.of("bigint"), result.block());
            assertEquals(1, calls.get());
            assertEquals(logging ? 1 : 0, events.list.size());
            if (logging) {
                var message = events.list.getFirst().getFormattedMessage();
                assertTrue(message.contains("O''Brien"), message);
                assertTrue(message.contains("SqlLoggingConfigTest.logsTheCallerWithoutChangingParameters"), message);
            }
        } finally {
            logger.detachAppender(events);
            events.stop();
        }
    }
}
