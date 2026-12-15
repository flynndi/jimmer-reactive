package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.GenericReactiveTransaction;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import reactor.core.publisher.Mono;

class PostgresCancellationTest extends PostgresTestSupport {

    @Test
    void rollbackWaitsForTheLockedInsertAndTheSamePoolConnectionCanBeReused() {
        var pool = new ConnectionPool(ConnectionPoolConfiguration.builder(factory).initialSize(0).maxSize(1).build());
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
