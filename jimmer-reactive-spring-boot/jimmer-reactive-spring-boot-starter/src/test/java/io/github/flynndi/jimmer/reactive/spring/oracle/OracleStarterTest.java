package io.github.flynndi.jimmer.reactive.spring.oracle;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.model.provider.ResolverNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeFetcher;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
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
    void parentLookupsSeeUncommittedRowsAndCancelRollsBackTheWholeStream() {
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", "r2dbc:" + NativeDatabases.ORACLE_R2DBC,
                "spring.r2dbc.pool.initial-size", 0, "spring.r2dbc.pool.max-size", 1))) {
            String table = SpringClientTestSupport.isolatedTable(context, TreeNode.class);
            context.refresh();
            var db = context.getBean(DatabaseClient.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var node = TreeNodeTable.$;
            var fields = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name());
            var rows = context.getBean(ReactorJSqlClient.class).createQuery(node)
                    .where(node.id().gt(1L)).orderBy(node.id()).select(node.fetch(fields)).stream(2);
            db.sql("create table " + table + "(node_id number(19) primary key, name varchar2(32), parent_id number(19))")
                    .then().block(TIMEOUT);
            try {
                var seed = db.sql("insert into " + table + " select level, 'n' || level, case when level > 1 then 1 end " +
                        "from dual connect by level <= 5");
                var parents = tx.transactional(seed.then().thenMany(rows)).take(3).map(n -> n.parent().name());
                assertEquals(List.of("n1", "n1", "n1"), parents.collectList().block(TIMEOUT));
                assertEquals(List.of(), tx.transactional(rows).collectList().block(TIMEOUT));
            } finally {
                db.sql("drop table " + table + " purge").then().block(TIMEOUT);
            }
        }
    }

    @Test
    void repeatedResolverQueriesShareOneTransactionSynchronization() {
        try (var context = SpringClientTestSupport.application(Map.of(
                "spring.r2dbc.url", "r2dbc:" + NativeDatabases.ORACLE_R2DBC,
                "spring.r2dbc.pool.initial-size", 0, "spring.r2dbc.pool.max-size", 1))) {
            String table = SpringClientTestSupport.isolatedTable(context, ResolverNode.class);
            context.registerBean("resolverEntities", EntityManager.class, () -> new EntityManager(ResolverNode.class),
                    bean -> bean.setPrimary(true));
            context.registerBean(ResolverNode.Label.class, ResolverNode.Label::new);
            context.refresh();
            var db = context.getBean(DatabaseClient.class);
            var tx = TransactionalOperator.create(context.getBean(R2dbcTransactionManager.class));
            var node = ResolverNodeTable.$;
            var rows = context.getBean(ReactorJSqlClient.class).createQuery(node).orderBy(node.id())
                    .select(node.fetch(ResolverNodeFetcher.$.label())).stream(1);
            db.sql("create table " + table + "(id number(19) primary key, name varchar2(40), parent_id number(19))")
                    .then().block(TIMEOUT);
            try {
                db.sql("insert into " + table + " select level, 'n' || level, null from dual connect by level <= 64")
                        .then().block(TIMEOUT);
                var checked = TransactionSynchronizationManager.forCurrentTransaction().flatMapMany(manager -> {
                    int before = manager.getSynchronizations().size();
                    return rows.doOnNext(row -> {
                        assertEquals("N" + row.id(), row.label());
                        assertEquals(before + 1, manager.getSynchronizations().size());
                    });
                });
                assertEquals(64L, tx.transactional(checked).count().block(TIMEOUT));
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
