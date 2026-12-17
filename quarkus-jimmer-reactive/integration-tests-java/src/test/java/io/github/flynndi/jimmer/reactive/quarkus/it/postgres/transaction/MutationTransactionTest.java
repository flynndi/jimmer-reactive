package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.StrictMutationProfile;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.core.Future;

@QuarkusTest
@TestProfile(StrictMutationProfile.class)
class MutationTransactionTest extends BookTestSupport {

    @Test
    void requiresAnActiveTransactionAndLeavesRollbackToTheCaller() throws Exception {
        var failure = assertThrows(ExecutionException.class, () -> await(rename(client)));
        var cause = assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(cause.getMessage().contains("requires an active transaction"), cause::getMessage);
        assertEquals("original", await(client.findById(TempBook.class, 1L)).name());

        var rollback = new IllegalStateException("rollback requested by caller");
        var transaction = pool.withTransaction(
                raw -> Future.fromCompletionStage(client.withConnection(new VertxReactiveConnection(raw), this::rename))
                        .compose(count -> {
                            assertEquals(1, count.intValue());
                            return Future.failedFuture(rollback);
                        }));
        failure = assertThrows(ExecutionException.class, () -> await(transaction.toCompletionStage()));
        assertSame(rollback, failure.getCause());
        assertEquals("original", await(client.findById(TempBook.class, 1L)).name());
    }

    private CompletionStage<Integer> rename(ReactiveJSqlClient sqlClient) {
        var book = TempBookTable.$;
        return sqlClient.createUpdate(book).set(book.name(), "changed").where(book.id().eq(1L)).execute();
    }
}
