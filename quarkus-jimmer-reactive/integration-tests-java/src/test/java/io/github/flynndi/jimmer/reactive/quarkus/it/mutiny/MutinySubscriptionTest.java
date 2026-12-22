package io.github.flynndi.jimmer.reactive.quarkus.it.mutiny;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.exception.EmptyResultException;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBookTable;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;

class MutinySubscriptionTest {

    private final List<PendingConnection> borrowed = new ArrayList<>();
    private final List<String> statements = new ArrayList<>();
    private int released;
    private final MutinyJSqlClient client = new MutinyJSqlClient(ReactiveJSqlClient.newBuilder()
            .setDialect(new VertxPostgresDialect())
            .setEntityManager(new EntityManager(TempBook.class))
            .setConnectionManager(ReactiveConnectionManager.of(() -> {
                var connection = new PendingConnection();
                borrowed.add(connection);
                return completedFuture(connection);
            }, connection -> {
                released++;
                return completedFuture(null);
            }))
            .build());

    @Test
    void cancellingAStreamWithoutDemandDoesNotAcquireAConnection() throws Exception {
        var book = TempBookTable.$;
        var query = client.createQuery(book).select(book.name());
        assertThrows(IllegalArgumentException.class, () -> query.stream(0));
        var sink = new ManualSubscriber<String>();
        query.stream().subscribe(sink);
        sink.cancel();
        assertTrue(borrowed.isEmpty());
        assertTrue(statements.isEmpty());
        assertEquals(0, sink.terminals());
    }

    @Test
    void eachSubscriptionRunsItsOwnQuery() {
        var book = TempBookTable.$;
        var names = client.createQuery(book).select(book.name()).execute();
        assertTrue(borrowed.isEmpty());
        assertTrue(statements.isEmpty());

        var first = names.subscribeAsCompletionStage();
        var second = names.subscribeAsCompletionStage();
        assertEquals(2, borrowed.size());
        assertEquals(2, statements.size());
        borrowed.get(1).reply("second");
        assertEquals(List.of("second"), second.resultNow());
        assertFalse(first.isDone());
        assertEquals(1, released);
        borrowed.get(0).reply("first");
        assertEquals(List.of("first"), first.resultNow());
        assertEquals(2, released);
    }

    @Test
    void idLookupWaitsForSubscriptionAndEmitsNullForMissingBook() {
        var lookup = client.findById(TempBook.class, 7L);
        assertTrue(borrowed.isEmpty());
        assertTrue(statements.isEmpty());

        var result = lookup.subscribeAsCompletionStage();
        assertEquals(1, statements.size());
        borrowed.getFirst().result.complete(new ReactiveResultSet(List.of()));
        assertNull(result.resultNow());
        assertEquals(1, released);
    }

    @Test
    void requiredLookupAndMapWaitForEachSubscription() {
        var lookup = client.findOneById(TempBook.class, 7L);
        var books = client.getEntities().findMapByIds(TempBookFetcher.$.name(), List.of(7L, 7L));
        assertTrue(borrowed.isEmpty());

        var missing = lookup.subscribeAsCompletionStage();
        borrowed.getFirst().result.complete(new ReactiveResultSet(List.of()));
        assertInstanceOf(EmptyResultException.class, missing.exceptionNow());

        var first = books.subscribeAsCompletionStage();
        borrowed.getLast().reply(7L, "first");
        assertEquals("first", first.resultNow().get(7L).name());
        var second = books.subscribeAsCompletionStage();
        borrowed.getLast().reply(7L, "second");
        assertEquals("second", second.resultNow().get(7L).name());
        assertEquals(3, released);
    }

    @Test
    void readsOnlyAfterSaveSucceedsAndStartsAgainOnResubscription() {
        var book = TempBookDraft.$.produce(draft -> draft.setId(7L).setName("Jimmer"));
        var pipeline = client.save(book).chain(saved -> client.findById(TempBook.class, saved.getModifiedEntity().id()));
        assertTrue(borrowed.isEmpty());
        assertTrue(statements.isEmpty());

        var failed = pipeline.subscribeAsCompletionStage();
        assertEquals(1, statements.size());
        assertTrue(statements.getFirst().startsWith("insert into "), statements::toString);
        var failure = new IllegalStateException("save failed");
        borrowed.getFirst().result.completeExceptionally(failure);
        assertSame(failure, failed.exceptionNow());
        assertEquals(1, borrowed.size());
        assertEquals(1, statements.size());
        assertEquals(1, released);

        var retried = pipeline.subscribeAsCompletionStage();
        assertEquals(2, statements.size());
        assertEquals(statements.getFirst(), statements.getLast());
        borrowed.get(1).reply(7L);
        assertEquals(3, statements.size());
        assertTrue(statements.getLast().startsWith("select "), statements::toString);
        assertFalse(retried.isDone());
        borrowed.get(2).reply(7L, "read back");
        assertEquals("read back", retried.resultNow().name());
        assertEquals(3, released);
    }

    @Test
    void batchCommandWaitsForSubscriptionAndStopsAfterFirstFailure() {
        var first = TempBookDraft.$.produce(d -> d.setId(3L).setName("first"));
        var second = TempBookDraft.$.produce(d -> d.setId(4L).setName("second"));
        var batch = client.saveEntitiesCommand(List.of(first, second))
                .setTransactionRequired(false)
                .execute();
        assertTrue(borrowed.isEmpty());
        assertTrue(statements.isEmpty());

        var result = batch.subscribeAsCompletionStage();
        assertEquals(1, borrowed.size());
        assertEquals(1, statements.size());
        var failure = new IllegalStateException("first write failed");
        borrowed.getFirst().result.completeExceptionally(failure);
        assertSame(failure, result.exceptionNow());
        assertEquals(1, statements.size());
        assertEquals(1, released);
    }

    private final class PendingConnection implements ReactiveConnection {
        private final CompletableFuture<ReactiveResultSet> result = new CompletableFuture<>();

        @Override
        public CompletableFuture<ReactiveResultSet> select(String sql, List<Object> args) {
            statements.add(sql);
            return result;
        }

        @Override
        public boolean isTransactionActive() {
            return false;
        }

        void reply(Object... columns) {
            result.complete(new ReactiveResultSet(List.of(index -> columns[index])));
        }
    }
}
