package io.github.flynndi.jimmer.reactive.spring.mariadb;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.sql.ast.impl.query.ForUpdate;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.babyfish.jimmer.sql.dialect.MariaDbDialect;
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

class MariaDbStarterTest {

    @Test
    void transactionCacheFollowsBusinessCommitAndRollback() {
        SpringClientTestSupport.assertTransactionCache(NativeDatabases.MARIADB);
    }

    @Test
    void bootUsesTheNativeConnectorAndSharesTheTransactionWithJimmer() {
        for (String type : List.of("io.asyncer.r2dbc.mysql.MySqlConnectionFactory",
                "io.r2dbc.postgresql.PostgresqlConnectionFactory", "org.mariadb.jdbc.Driver")) {
            assertThrows(ClassNotFoundException.class, () -> Class.forName(type, false, getClass().getClassLoader()), type);
        }
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", "r2dbc:" + NativeDatabases.MARIADB, "spring.r2dbc.pool.enabled", false))) {
            context.refresh();
            var factory = context.getBean(ConnectionFactory.class);
            assertEquals(R2dbcDriver.MARIADB, R2dbcDriver.from(factory));
            var runtime = SpringClientTestSupport.runtime(context);
            var dialect = assertInstanceOf(MariaDbDialect.class, runtime.getDialect());
            assertThrows(IllegalArgumentException.class, () -> dialect.renderForUpdate(new BatchSqlBuilder(runtime),
                    new ForUpdate(LockMode.UPDATE, LockWait.SKIP_LOCKED)));

            // A temporary table is visible only to the connection enlisted by Spring.
            var db = context.getBean(DatabaseClient.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var table = SysUserTable.$;
            var read = context.getBean(ReactorJSqlClient.class).createQuery(table)
                    .where(table.id().eq(41L)).select(table.account()).forUpdate().fetchOne();
            var work = db.sql("create temporary table SYS_USER(ID bigint primary key, ACCOUNT varchar(32))").then()
                    .then(db.sql("insert into SYS_USER values (:id, :account)")
                            .bind("id", 41L).bind("account", "maria").then())
                    .then(read);
            assertEquals("maria", tx.transactional(work).block(Duration.ofSeconds(15)));
        }
    }

    @Test
    void springRollsBackTheGeneratedIdWrite() {
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", "r2dbc:" + NativeDatabases.MARIADB, "spring.r2dbc.pool.enabled", false,
                "jimmer.reactive.mutation-transaction-required", true))) {
            String table = SpringClientTestSupport.isolatedUserTable(context);
            context.refresh();
            var db = context.getBean(DatabaseClient.class);
            var timeout = Duration.ofSeconds(15);
            db.sql("create table " + table + " (ID bigint auto_increment primary key, " +
                    "ACCOUNT varchar(32) not null) engine=InnoDB auto_increment=41").then().block(timeout);
            try {
                SpringClientTestSupport.assertIdentityRollback(context, table);
            } finally {
                db.sql("drop table " + table).then().block(timeout);
            }
        }
    }
}
