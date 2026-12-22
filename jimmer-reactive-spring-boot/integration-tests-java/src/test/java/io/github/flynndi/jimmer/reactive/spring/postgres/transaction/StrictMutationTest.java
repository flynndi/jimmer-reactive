package io.github.flynndi.jimmer.reactive.spring.postgres.transaction;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.transaction.TransactionDefinition.PROPAGATION_SUPPORTS;

import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;
import org.springframework.r2dbc.connection.DelegatingConnectionFactory;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Mono;

class StrictMutationTest extends PostgresTestSupport {

    private final AtomicInteger statements = new AtomicInteger();

    private ReactorJSqlClient countingClient(ConnectionFactory source, boolean strict) {
        // The complete entity takes the single INSERT ... ON CONFLICT ... RETURNING path.
        return client(source, strict, new R2dbcReactiveExecutor((connection, sql, args) -> {
            statements.incrementAndGet();
            return ReactiveExecutor.DEFAULT.select(connection, sql, args);
        }));
    }

    @Test
    void strictModeChecksBeforeSqlAndOnlyWhenSubscribed() {
        var save = countingClient(factory, true).save(user(1L));
        assertEquals(0, statements.get());
        assertRejected(save);
        assertEquals(1, await(tx.transactional(save)).getTotalAffectedRowCount());
        assertEquals(1, statements.get());
        assertEquals(1, await(countingClient(factory, false).save(user(2L))).getTotalAffectedRowCount());
        assertEquals(2, statements.get());
    }

    @Test
    void synchronizedConnectionWithoutActualTransactionIsInsufficient() {
        var supports = TransactionalOperator.create(new R2dbcTransactionManager(factory),
                new DefaultTransactionDefinition(PROPAGATION_SUPPORTS));
        assertRejected(supports.transactional(synchronizedWrite(factory, false)));
    }

    @Test
    void manualTransactionSynchronizedWithAnotherFactoryDoesNotParticipate() {
        var other = new DelegatingConnectionFactory(factory) {
            @Override
            public Mono<? extends Connection> create() {
                return super.create().flatMap(c -> Mono.from(c.beginTransaction()).thenReturn(c));
            }
        };
        assertRejected(tx.transactional(synchronizedWrite(other, true)));
        var t = TreeNodeTable.$;
        var foreign = client(other, false).createQuery(t).select(t.name()).stream();
        assertRejected(tx.transactional(foreign.collectList()));
    }

    @Test
    void explicitConnectionMustBelongToThisFactoryAndTransaction() {
        var sql = countingClient(factory, true);
        var external = await(Mono.from(factory.create()));
        try {
            await(Mono.from(external.beginTransaction()));
            var connection = new R2dbcReactiveConnection(external);
            var write = sql.withConnection(connection, bound -> bound.save(user(1L)));
            assertRejected(write);
            assertRejected(tx.transactional(write));
            var t = TreeNodeTable.$;
            var read = client(factory, false).withConnection(connection,
                    bound -> bound.createQuery(t).select(t.name()).stream(1).single());
            assertRejected(tx.transactional(read));
            assertFalse(external.isAutoCommit());
            await(Mono.from(external.rollbackTransaction()));
        } finally {
            await(Mono.from(external.close()));
        }
        var saved = await(tx.transactional(db.inConnection(
                connection -> sql.withConnection(new R2dbcReactiveConnection(connection), bound -> bound.save(user(2L))))));
        assertEquals(1, saved.getTotalAffectedRowCount());
        assertEquals(1, statements.get());
    }

    @Test
    void explicitStreamMustUseTheConnectionBoundToThisSubscription() {
        var sql = client(factory, false);
        var t = TreeNodeTable.$;
        var identity = db.sql("select name from tree_node").mapValue(String.class).one();
        var stream = db.inConnection(c -> sql.withConnection(new R2dbcReactiveConnection(c),
                bound -> bound.createQuery(t).select(t.name()).stream(1).single()));
        var probe = tx.transactional(identity.flatMap(expected -> stream
                .doOnNext(id -> assertEquals(expected, id))
                .then(identity).doOnNext(id -> assertEquals(expected, id))));
        assertNotEquals(await(probe), await(probe));
    }

    private Mono<Void> synchronizedWrite(ConnectionFactory source, boolean actual) {
        return DatabaseClient.create(source).sql("select 1").then()
                .then(TransactionSynchronizationManager.forCurrentTransaction())
                .doOnNext(sm -> {
                    assertEquals(actual, sm.isActualTransactionActive());
                    assertTrue(sm.hasResource(source));
                })
                .then(countingClient(source, true).save(user(1L))).then();
    }

    private void assertRejected(Mono<?> operation) {
        var failure = assertThrows(IllegalStateException.class, () -> await(operation));
        assertTrue(failure.getMessage().contains("active transaction"), failure::getMessage);
        assertEquals(0, statements.get());
    }
}
