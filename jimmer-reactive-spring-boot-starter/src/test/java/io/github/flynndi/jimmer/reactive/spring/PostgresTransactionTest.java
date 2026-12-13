package io.github.flynndi.jimmer.reactive.spring;

import io.r2dbc.spi.ConnectionFactory;
import org.babyfish.jimmer.sql.model.SysUser;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class PostgresTransactionTest extends PostgresTestSupport {

    static class Writer {
        private final ReactorJSqlClient sql;
        private final DatabaseClient db;

        Writer(ReactorJSqlClient sql, DatabaseClient db) {
            this.sql = sql;
            this.db = db;
        }

        @Transactional
        public Mono<SysUser> write(long secondId) {
            return sql.save(user(1L))
                    .then(db.sql("insert into sys_user(id) values ($1)").bind(0, secondId).then())
                    .then(sql.findOneById(SysUser.class, 1L));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void mixedWritesCommitOrRollBackTogether(boolean declarative) {
        try (var context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test",
                    Map.of("jimmer.reactive.mutation-transaction-required", true)));
            context.registerBean(ConnectionFactory.class, () -> factory);
            context.register(R2dbcStarterTest.Application.class, Writer.class);
            context.refresh();
            var client = context.getBean(ReactorJSqlClient.class);
            assertThrows(IllegalStateException.class, () -> await(client.save(user(0L))));
            var writer = new Writer(client, context.getBean(DatabaseClient.class));
            var proxy = context.getBean(Writer.class);
            var ids = db.sql("select id from sys_user order by id").mapValue(Long.class).all().collectList();

            // The second statement violates the primary key. Observe from a fresh connection after rollback.
            var failing = declarative ? proxy.write(1L) : tx.transactional(writer.write(1L));
            assertThrows(DataIntegrityViolationException.class, () -> await(failing));
            assertTrue(await(ids).isEmpty());

            var success = declarative ? proxy.write(2L) : tx.transactional(writer.write(2L));
            assertEquals("saved", await(success).description());
            assertEquals(List.of(1L, 2L), await(ids));
        }
    }
}
