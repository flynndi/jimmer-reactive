package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.transaction.TransactionDefinition.*;

import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import reactor.core.scheduler.Schedulers;

class PostgresPropagationTest extends PostgresTestSupport {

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
}
