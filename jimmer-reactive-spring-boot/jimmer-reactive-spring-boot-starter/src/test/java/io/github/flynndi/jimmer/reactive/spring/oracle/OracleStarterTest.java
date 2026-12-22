package io.github.flynndi.jimmer.reactive.spring.oracle;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.ConnectionFactory;

class OracleStarterTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() {
        SpringClientTestSupport.assertTransactionCache(NativeDatabases.ORACLE_R2DBC);
    }

    @Test
    void cancelsTheCursorBeforeReusingTheOnlyConnection() {
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", "r2dbc:" + NativeDatabases.ORACLE_R2DBC,
                "spring.r2dbc.pool.initial-size", 0, "spring.r2dbc.pool.max-size", 1))) {
            String table = SpringClientTestSupport.isolatedUserTable(context);
            context.refresh();
            var db = context.getBean(DatabaseClient.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var user = SysUserTable.$;
            var rows = context.getBean(ReactorJSqlClient.class).createQuery(user)
                    .where(user.id().gt(0L)).orderBy(user.id()).select(user.account()).stream(1);
            db.sql("create table " + table + " (ID number(19) primary key, ACCOUNT varchar2(32))").then().block(TIMEOUT);
            try {
                var seed = db.sql("insert into " + table + " select level, 'u' || level from dual connect by level <= 5");
                var first = tx.transactional(seed.then().thenMany(rows)).take(2).collectList();
                assertEquals(List.of("u1", "u2"), first.block(TIMEOUT));
                assertEquals(List.of(), tx.transactional(rows).collectList().block(TIMEOUT));
            } finally {
                db.sql("drop table " + table + " purge").then().block(TIMEOUT);
            }
        }
    }

    @Test
    void springReadsTheGeneratedNumberBeforeRollingBack() {
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", "r2dbc:" + NativeDatabases.ORACLE_R2DBC, "spring.r2dbc.pool.enabled", false,
                "jimmer.reactive.mutation-transaction-required", true))) {
            String table = SpringClientTestSupport.isolatedUserTable(context);
            context.refresh();
            assertEquals(R2dbcDriver.ORACLE, R2dbcDriver.from(context.getBean(ConnectionFactory.class)));
            assertInstanceOf(OracleDialect.class, SpringClientTestSupport.runtime(context).getDialect());
            var db = context.getBean(DatabaseClient.class);
            db.sql("create table " + table + " (ID number(19) generated always as identity (start with 41) primary key, " +
                    "ACCOUNT varchar2(32) not null)").then().block(TIMEOUT);
            try {
                SpringClientTestSupport.assertIdentityRollback(context, table);
            } finally {
                db.sql("drop table " + table + " purge").then().block(TIMEOUT);
            }
        }
    }
}
