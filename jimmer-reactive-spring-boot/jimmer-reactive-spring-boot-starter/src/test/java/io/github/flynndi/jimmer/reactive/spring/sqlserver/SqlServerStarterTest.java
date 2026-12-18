package io.github.flynndi.jimmer.reactive.spring.sqlserver;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Map;

import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.core.DatabaseClient;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.ConnectionFactory;

class SqlServerStarterTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() {
        SpringClientTestSupport.assertTransactionCache(NativeDatabases.SQL_SERVER);
    }

    @Test
    void springReadsOutputIdentityInTheSameTransactionAndRollsBack() {
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", "r2dbc:" + NativeDatabases.SQL_SERVER, "spring.r2dbc.pool.enabled", false,
                "jimmer.reactive.mutation-transaction-required", true))) {
            String table = SpringClientTestSupport.isolatedUserTable(context);
            context.refresh();
            var factory = context.getBean(ConnectionFactory.class);
            assertEquals(R2dbcDriver.SQL_SERVER, R2dbcDriver.from(factory));
            assertInstanceOf(SqlServerDialect.class, SpringClientTestSupport.runtime(context).getDialect());
            var db = context.getBean(DatabaseClient.class);
            db.sql("create table " + table + " (ID bigint identity(41,1) primary key, " +
                    "ACCOUNT nvarchar(32) not null, DESCRIPTION nvarchar(32))").then().block(TIMEOUT);
            try {
                SpringClientTestSupport.assertIdentityRollback(context, table);
            } finally {
                db.sql("drop table " + table).then().block(TIMEOUT);
            }
        }
    }
}
