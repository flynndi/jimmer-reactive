package io.github.flynndi.jimmer.reactive.spring.postgres.transaction;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.transaction.TransactionDefinition.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserProps;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.reactive.GenericReactiveTransaction;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringContextTestSupport;
import io.github.flynndi.jimmer.reactive.spring.transaction.SpringConnectionManager;
import io.github.flynndi.jimmer.reactive.testing.PostgresStreamTests;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

class SpringTransactionTest extends PostgresTestSupport {

    static class Writer {
        private final ReactorJSqlClient sql;
        private final DatabaseClient db;

        Writer(ReactorJSqlClient sql, DatabaseClient db) {
            this.sql = sql;
            this.db = db;
        }

        @Transactional
        public Flux<Long> writeAndStream(boolean fail) {
            var user = SysUserTable.$;
            var ids = sql.createQuery(user).orderBy(user.id()).select(user.id()).stream(2);
            return sql.save(user(9L)).thenMany(ids).map(id -> {
                if (fail && id == 3L)
                    throw new IllegalArgumentException("mapping row 3");
                return id;
            });
        }

        @Transactional
        public Mono<SysUser> write(long secondId) {
            return sql.save(user(1L))
                    .then(db.sql("insert into sys_user(id) values ($1)").bind(0, secondId).then())
                    .then(sql.findOneById(SysUser.class, 1L));
        }
    }

    @Test
    void recoveredUniqueConflictLeavesSpringTransactionUsable() {
        var client = client(factory, true);
        var conflict = SysUserDraft.$.produce(user(2L), draft -> draft.setAccount("user1"));
        var work = client.save(user(1L)).then(client.save(conflict))
                .onErrorResume(SaveException.NotUnique.class, error -> {
                    assertTrue(error.isMatched(SysUserProps.ACCOUNT));
                    return client.save(user(3L));
                });
        assertEquals(3L, await(tx.transactional(work)).getModifiedEntity().id());
        assertEquals(List.of(1L, 3L), await(db.sql("select id from sys_user order by id")
                .mapValue(Long.class).all().collectList()));
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void mixedWritesCommitOrRollBackTogether(boolean declarative) {
        try (var context = writerContext()) {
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

    private AnnotationConfigApplicationContext writerContext() {
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test",
                Map.of("jimmer.reactive.mutation-transaction-required", true, "spring.sql.init.mode", "never")));
        context.registerBean(ConnectionFactory.class, () -> factory);
        context.register(SpringContextTestSupport.Application.class, Writer.class);
        context.refresh();
        return context;
    }

    private Mono<Boolean> seedAndObserveMarker() {
        await(db.sql("insert into sys_user(id) select generate_series(1, 8)").then());
        return db.sql("select exists(select from sys_user where id = 9)").mapValue(Boolean.class).one();
    }

    @Test
    void declarativeFluxCoversMappingAndCommitsOnlyAfterTheLastRow() {
        var marker = seedAndObserveMarker();
        try (var context = writerContext()) {
            var writer = context.getBean(Writer.class);
            var rows = writer.writeAndStream(false);
            assertFalse(await(marker));
            var error = assertThrows(IllegalArgumentException.class,
                    () -> await(writer.writeAndStream(true).collectList()));
            assertEquals("mapping row 3", error.getMessage());
            assertFalse(await(marker));
            // Probe outside the proxy's transaction while demand is paused after the first row.
            var observed = rows.concatMap(id -> id == 1L
                    ? marker.doOnNext(committed -> assertFalse(committed)).thenReturn(id)
                    : Mono.just(id), 0);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L), await(observed.collectList()));
            assertTrue(await(marker));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void takeInsideTransactionCommitsButTakeOutsideCancelsAndRollsBack(boolean inside) {
        var marker = seedAndObserveMarker();
        var pool = newPool();
        try {
            var database = DatabaseClient.create(pool);
            var backend = database.sql("select pg_backend_pid()").mapValue(Integer.class).one();
            var pid = await(backend);
            var transaction = TransactionalOperator.create(new R2dbcTransactionManager(pool));
            var rows = new Writer(client(pool, true), database).writeAndStream(false);
            var three = inside ? transaction.transactional(rows.take(3)) : transaction.transactional(rows).take(3);
            assertEquals(List.of(1L, 2L, 3L), await(three.collectList()));

            // Downstream can see three rows before cancellation cleanup finishes. Wait for the only lease.
            assertEquals(pid, await(backend));
            assertEquals(inside, await(marker));
        } finally {
            await(pool.disposeLater());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 128, 129, 256, 100_000 })
    void streamsOrderedQueriesThroughOnePoolSlot(int rows, TestReporter report) throws Exception {
        var pool = newPool();
        var tx = TransactionalOperator.create(new R2dbcTransactionManager(pool));
        var connections = SpringConnectionManager.forFactory(pool);
        var transactions = new ReactiveConnectionManager() {
            @Override
            public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
                return tx.transactional(connections.flatMap(c -> Mono.fromCompletionStage(c.execute(work)))).toFuture();
            }
        };
        try (AutoCloseable dispose = () -> await(pool.disposeLater())) {
            var observer = await(Mono.from(factory.create()));
            try (AutoCloseable close = () -> await(Mono.from(observer.close()))) {
                var backend = DatabaseClient.create(pool).sql("select pg_backend_pid()").mapValue(Integer.class).one();
                var pid = await(backend);
                PostgresStreamTests.verify(rows, new R2dbcReactiveConnection(observer), transactions,
                        new R2dbcPostgresDialect(), R2dbcReactiveExecutor.INSTANCE, report);
                assertEquals(pid, await(backend));
            }
        }
    }

    private ConnectionPool newPool() {
        return new ConnectionPool(ConnectionPoolConfiguration.builder(factory).initialSize(0).maxSize(1).build());
    }

    @Test
    void preparedReadSeesSpringTransactionIdAndBackendOnEachSubscription() {
        var sql = client(factory, false);
        var read = sql.findById(TreeNode.class, 1L).map(TreeNode::name);
        var probe = db.sql("select name from tree_node").mapValue(String.class).one()
                .publishOn(Schedulers.parallel())
                .flatMap(expected -> read.doOnNext(actual -> assertEquals(expected, actual)))
                .as(tx::transactional);
        String first = await(probe);
        assertNotNull(first);
        assertNotEquals(first, await(probe));
        assertNull(await(sql.findById(TreeNode.class, 2L)));
        assertThrows(EmptyResultException.class, () -> await(sql.findOneById(TreeNode.class, 2L)));
    }

    @ParameterizedTest
    @ValueSource(ints = { PROPAGATION_REQUIRED, PROPAGATION_REQUIRES_NEW, PROPAGATION_NOT_SUPPORTED })
    void respectsPropagationAndRestoresOuterConnection(int propagation) {
        var nested = TransactionalOperator.create(new R2dbcTransactionManager(factory),
                new DefaultTransactionDefinition(propagation));
        var read = client(factory, false).findOneById(TreeNode.class, 1L).map(TreeNode::name);
        var probe = read.flatMap(outer -> nested.transactional(read).flatMap(inner -> {
            boolean joined = propagation == PROPAGATION_REQUIRED;
            // Compare both txid_current() and pg_backend_pid() from the same projection.
            assertEquals(joined, outer.split("/")[0].equals(inner.split("/")[0]));
            assertEquals(joined, outer.split("/")[1].equals(inner.split("/")[1]));
            return read.doOnNext(restored -> assertEquals(outer, restored));
        }));
        assertNotNull(await(tx.transactional(probe)));
    }

    @Test
    void rollbackWaitsForTheLockedInsertAndTheSamePoolConnectionCanBeReused() {
        var pool = newPool();
        var rollback = new AtomicBoolean();
        var manager = new R2dbcTransactionManager(pool) {
            @Override
            protected Mono<Void> doRollback(TransactionSynchronizationManager sm, GenericReactiveTransaction status) {
                rollback.set(true);
                return super.doRollback(sm, status);
            }
        };
        var transaction = TransactionalOperator.create(manager);
        var sql = client(pool, true);
        var backend = DatabaseClient.create(pool).sql("select pg_backend_pid()").mapValue(Integer.class).one();
        try {
            int pid = await(backend);
            // As in the Quarkus cancellation test, a sequence records attempts even after rollback.
            await(db.sql("alter table sys_user add column attempt bigserial").then());
            await(tx.transactional(db.sql("lock table sys_user in share mode").then().then(Mono.defer(() -> {
                var pending = transaction.transactional(sql.save(user(1L)).then(sql.save(user(2L)))).toFuture();
                return db.sql("select pg_backend_pid() = any(pg_blocking_pids($1))")
                        .bind(0, pid).mapValue(Boolean.class).one()
                        .filter(Boolean::booleanValue)
                        .repeatWhenEmpty(200, attempts -> attempts.delayElements(Duration.ofMillis(20)))
                        .doOnNext(blocked -> {
                            assertTrue(pending.cancel(false));
                            assertFalse(rollback.get(), "Spring started rollback while the INSERT was still blocked");
                        })
                        .doFinally(ignored -> pending.cancel(false));
            }))));
            assertEquals(pid, await(backend));
            assertTrue(rollback.get());
            assertEquals(0L, await(db.sql("select count(*) from sys_user").mapValue(Long.class).one()));
            assertEquals(1L, await(db.sql("select last_value from sys_user_attempt_seq where is_called")
                    .mapValue(Long.class).one()));
            assertEquals(1, await(transaction.transactional(sql.save(user(3L)))).getTotalAffectedRowCount());
        } finally {
            await(pool.disposeLater());
        }
    }
}
