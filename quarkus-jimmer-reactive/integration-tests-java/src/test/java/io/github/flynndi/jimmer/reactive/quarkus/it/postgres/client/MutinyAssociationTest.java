package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.client;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.ReadingMember;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.ReadingMemberProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.StrictMutationProfile;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(StrictMutationProfile.class)
class MutinyAssociationTest {

    @Inject
    MutinyJSqlClient client;
    @Inject
    Pool pool;
    @Inject
    Vertx vertx;
    @Inject
    TransactionTestSupport.Boundary boundary;

    @BeforeEach
    void createTables() throws Exception {
        await(pool.query("""
                create temporary table jr_reading_member(id bigint primary key);
                insert into pg_temp.jr_reading_member values (1), (2), (7), (8);
                create temporary table jr_member_follow(
                    member_id bigint references pg_temp.jr_reading_member,
                    followed_id bigint references pg_temp.jr_reading_member,
                    primary key(member_id, followed_id)
                )
                """).execute().toCompletionStage());
    }

    @AfterEach
    void dropTables() throws Exception {
        await(pool.query("drop table if exists pg_temp.jr_member_follow, pg_temp.jr_reading_member")
                .execute().toCompletionStage());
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

    @Test
    void deletingAMemberRollsBackBothDirectionsAndCanBeResubscribed() throws Exception {
        var follows = client.getAssociations(ReadingMemberProps.FOLLOWING);
        assertEquals(2, inTransaction(follows.insertAll(List.of(new Tuple2<>(1L, 7L), new Tuple2<>(8L, 1L)))));
        var delete = client.deleteByIds(ReadingMember.class, List.of(1L, 1L));
        var rollback = new IllegalStateException("rollback member deletion");
        var failure = assertThrows(ExecutionException.class, () -> inTransaction(delete.invoke(result -> {
            assertEquals(1, result.getAffectedRowCount(ReadingMember.class));
            assertEquals(2, result.getAffectedRowCount(ReadingMemberProps.FOLLOWING));
            throw rollback;
        })));
        assertSame(rollback, failure.getCause());
        assertEquals(3, inTransaction(delete).getTotalAffectedRowCount());
        assertEquals(0, inTransaction(delete).getTotalAffectedRowCount());
    }

    private <T> T inTransaction(Uni<T> operation) throws Exception {
        return await(onContext(safeContext(vertx), () -> boundary.run(() -> operation)));
    }
}
