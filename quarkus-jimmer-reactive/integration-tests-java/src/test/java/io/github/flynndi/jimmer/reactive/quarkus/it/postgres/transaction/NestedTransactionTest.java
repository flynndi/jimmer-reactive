package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static jakarta.transaction.Transactional.TxType.REQUIRED;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.TxEntryTable;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;

@QuarkusTest
@TestProfile(TransactionRowsTestSupport.Strict.class)
class NestedTransactionTest extends TransactionRowsTestSupport {
    @Inject
    OuterWriter outer;

    @Test
    void nestedRequiredCommitsBothRowsOnOnePostgresConnection() throws Exception {
        await(onContext(safeContext(vertx), () -> outer.writePair(1L, 2L)));
        assertEquals(List.of(1L, 2L), ids());
    }

    @Test
    void assemblingOnAWorkerThenSubscribingOnTheEventLoopFailsBeforeTheFirstWrite() throws Exception {
        var assembled = await(vertx.executeBlocking(() -> {
            assertTrue(Context.isOnWorkerThread());
            return outer.writePair(1L, 2L);
        }).toCompletionStage());
        var subscribed = onContext(safeContext(vertx), () -> assembled);
        var failure = assertThrows(ExecutionException.class, () -> await(subscribed)).getCause();
        assertInstanceOf(IllegalStateException.class, failure);
        assertTrue(failure.getMessage().contains("requires an active transaction"), failure::getMessage);
        assertEquals(List.of(), ids());
    }

    @Test
    void outerFailureRollsBackBothWritesAndTheSameContextCanCommitAgain() throws Exception {
        var context = safeContext(vertx);
        var rollback = new IllegalStateException("outer operation failed after the inner write");
        var failed = onContext(context, () -> outer.failAfterPair(1L, 2L, rollback));
        assertSame(rollback, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
        assertEquals(List.of(), ids());

        await(onContext(context, () -> outer.writePair(3L, 4L)));
        assertEquals(List.of(3L, 4L), ids());
    }

    @Alternative
    @ApplicationScoped
    public static class OuterWriter {
        @Inject
        MutinyJSqlClient sql;
        @Inject
        InnerWriter inner;

        @Transactional(REQUIRED)
        public Uni<Void> writePair(long first, long second) {
            return nestedWrites(first, second);
        }

        @Transactional(REQUIRED)
        public Uni<Void> failAfterPair(long first, long second, RuntimeException failure) {
            return nestedWrites(first, second).chain(() -> Uni.createFrom().failure(failure));
        }

        private Uni<Void> nestedWrites(long first, long second) {
            return insert(sql, first).chain(() -> connectionAndTransaction(sql, first))
                    .chain(outerStamp -> inner.write(first, second)
                            .invoke(innerStamp -> assertEquals(outerStamp, innerStamp)))
                    .replaceWithVoid();
        }
    }

    @Alternative
    @ApplicationScoped
    public static class InnerWriter {
        @Inject
        MutinyJSqlClient sql;

        @Transactional(REQUIRED)
        public Uni<Tuple2<Integer, String>> write(long outerId, long innerId) {
            // Reading the outer writer's row also proves visibility before the outer method returns.
            return insert(sql, innerId).chain(() -> connectionAndTransaction(sql, outerId));
        }
    }

    private static Uni<Tuple2<Integer, String>> connectionAndTransaction(MutinyJSqlClient sql, long id) {
        var entry = TxEntryTable.$;
        return sql.createQuery(entry).where(entry.id().eq(id)).select(
                Expression.numeric().sql(Integer.class, "pg_backend_pid()"),
                Expression.string().sql("pg_current_xact_id()::text")).fetchOne();
    }
}
