package io.github.flynndi.jimmer.reactive.spring.oracle;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Map;

import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.core.DatabaseClient;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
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
