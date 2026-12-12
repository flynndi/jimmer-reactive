package io.github.flynndi.jimmer.reactive.quarkus.it;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import jakarta.inject.Inject;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.ExecutionException;

import static io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

@QuarkusTest
@TestProfile(MutationTransactionTest.Strict.class)
class MutinyAssociationTest {

    @Inject MutinyJSqlClient client;
    @Inject Pool pool;
    @Inject Vertx vertx;
    @Inject TransactionTestSupport.Boundary boundary;

    @BeforeEach
    void createTable() throws Exception {
        await(pool.query("""
                create temporary table jr_member_follow(
                    member_id bigint, followed_id bigint, primary key(member_id, followed_id)
                )
                """).execute().toCompletionStage());
    }

    @AfterEach
    void dropTable() throws Exception {
        await(pool.query("drop table if exists pg_temp.jr_member_follow").execute().toCompletionStage());
    }

    @Test
    void strictWritesFailBeforeAnyAssociationChangeOutsideATransaction() throws Exception {
        var insert = client.getAssociations(ReadingMemberProps.FOLLOWING).insert(1L, 7L);
        var failure = assertThrows(ExecutionException.class, () -> await(insert.subscribeAsCompletionStage()));
        var cause = assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(cause.getMessage().contains("requires an active transaction"), cause::getMessage);
        assertEquals(1, inTransaction(insert));
    }

    @Test
    void commandOptionsAreIndependentAndEachSubscriptionUsesItsOwnTransaction() throws Exception {
        var follows = client.getAssociations(ReadingMemberProps.FOLLOWING).ignoreConflict();
        var base = follows.saveCommand(1L, 7L);
        var replace = base.deleteUnnecessary(true).execute();
        var add = base.ignoreConflict(false).ignoreConflict(null).execute();
        var remove = client.getAssociations(AssociationType.of(ReadingMemberProps.FOLLOWING))
                .reverse().deleteCommand(7L, 1L).execute();

        assertEquals(1, inTransaction(add));
        assertEquals(1, inTransaction(follows.insert(1L, 8L)));
        assertEquals(0, inTransaction(add));
        assertEquals(1, inTransaction(replace));
        assertEquals(1, inTransaction(remove));
        assertEquals(0, inTransaction(remove));
    }

    @Test
    void batchShortcutJoinsTheFrameworkTransactionAndCanBeRetriedAfterRollback() throws Exception {
        var follows = client.getAssociations(ReadingMemberProps.FOLLOWING.unwrap());
        var insert = follows.insertAll(List.of(new Tuple2<>(1L, 7L), new Tuple2<>(2L, 8L)));
        var rollback = new IllegalStateException("rollback follows");
        var failure = assertThrows(ExecutionException.class, () -> inTransaction(insert.invoke(count -> {
            assertEquals(2, count);
            throw rollback;
        })));
        assertSame(rollback, failure.getCause());
        assertEquals(2, inTransaction(insert));
        assertEquals(2, inTransaction(follows.deleteAllCommand(List.of(1L, 2L), List.of(7L, 8L)).execute()));
    }

    private int inTransaction(Uni<Integer> operation) throws Exception {
        return await(onContext(safeContext(vertx), () -> boundary.run(() -> operation)));
    }
}
