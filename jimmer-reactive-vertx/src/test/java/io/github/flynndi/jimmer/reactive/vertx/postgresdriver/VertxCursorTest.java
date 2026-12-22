package io.github.flynndi.jimmer.reactive.vertx.postgresdriver;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.pgclient.spi.PgDriver;
import io.vertx.sqlclient.Cursor;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import io.vertx.sqlclient.data.Numeric;
import io.vertx.sqlclient.impl.RowSetImpl;
import io.vertx.sqlclient.spi.DatabaseMetadata;

class VertxCursorTest {

    private static final Vertx VERTX = Vertx.vertx();
    private final Context owner = VERTX.getOrCreateContext();
    private final ManualSubscriber<ReactiveResultSet.Row> sink = new ManualSubscriber<>();
    private final BlockingQueue<String> calls = new LinkedBlockingQueue<>();
    private final Promise<PreparedStatement> prepared = Promise.promise();
    private final Promise<RowSet<Row>> read = Promise.promise();
    private final ArrayDeque<Future<RowSet<Row>>> batches = new ArrayDeque<>(List.of(read.future()));
    private final Promise<Void> cursorClosed = Promise.promise();
    private final Promise<Void> statementClosed = Promise.promise();
    private volatile Transaction transaction = newTransaction();

    @AfterAll
    static void stop() throws Exception {
        await(VERTX.close().toCompletionStage());
    }

    @Test
    void rejectsWrongDialectAndMissingTransactionBeforePrepare() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> adapter().validateDialect(new MySqlDialect()));
        transaction = null;
        assertInstanceOf(IllegalStateException.class, failure(stream()));
        assertTrue(calls.isEmpty());
    }

    @Test
    void noPreparationWithoutPositiveDemand() throws Exception {
        var work = stream();
        sink.cancel();
        await(work);
        assertEquals(0, sink.terminals());
        assertTrue(calls.isEmpty());
    }

    @Test
    void prepareFailureReturnsTheSameErrorToBothObservers() throws Exception {
        var work = stream();
        sink.request(1);
        expect("prepare");
        var error = new IllegalStateException("prepare");
        prepared.fail(error);
        assertSame(error, failure(work));
        assertSame(error, sink.failure());
        assertEquals(1, sink.terminals());
        assertTrue(calls.isEmpty());
    }

    @Test
    void cancelledPrepareClosesOnlyTheLateStatement() throws Exception {
        var work = stream();
        sink.request(1);
        expect("prepare");
        sink.cancel();
        prepared.complete(statement());
        expect("statement.close");
        assertFalse(work.toCompletableFuture().isDone());
        statementClosed.complete();
        await(work);
        assertEquals(0, sink.terminals());
        assertTrue(calls.isEmpty());
    }

    @Test
    void synchronousCursorFailureStillClosesTheStatement() throws Exception {
        var work = stream();
        sink.request(1);
        var error = new IllegalArgumentException("invalid arguments");
        prepared.complete(proxy(PreparedStatement.class, (p, method, args) -> {
            if (method.getName().equals("cursor"))
                throw error;
            record("statement." + method.getName());
            return statementClosed.future();
        }));
        expect("prepare", "statement.close");
        assertFalse(work.toCompletableFuture().isDone());
        statementClosed.complete();
        assertSame(error, failure(work));
    }

    @Test
    void cancelDrainsTheReadBeforeClosingEachResourceOnce() throws Exception {
        var work = startRead();
        sink.request(10);
        sink.cancel();
        sink.cancel();
        read.complete(rows(1, 2));
        expect("cursor.close");
        assertTrue(calls.isEmpty());
        cursorClosed.complete();
        expect("statement.close");
        assertFalse(work.toCompletableFuture().isDone());
        statementClosed.complete();
        await(work);
        assertTrue(sink.awaitItems(0, Duration.ZERO).isEmpty());
        assertEquals(0, sink.terminals());
        assertTrue(calls.isEmpty());
    }

    @Test
    void managerCancellationDoesNotSkipCleanupOrReleaseEarly() throws Exception {
        var pool = proxy(Pool.class, (p, method, args) -> {
            assertEquals("getConnection", method.getName());
            return Future.succeededFuture(raw());
        });
        var manager = VertxReactiveConnection.manager(pool);
        var work = await(CompletableFuture.supplyAsync(
                () -> manager.execute(db -> db.stream("select $1", List.of(new byte[] { 42 }), 2, sink)),
                command -> owner.runOnContext(v -> command.run())));
        sink.request(2);
        prepared.complete(statement());
        expect("prepare", "cursor", "read 2");
        assertTrue(work.toCompletableFuture().cancel(false));
        sink.cancel();
        read.complete(rows(1, 2));
        expect("cursor.close");
        cursorClosed.complete();
        expect("statement.close");
        assertTrue(calls.isEmpty());
        statementClosed.complete();
        expect("release");
        assertEquals(0, sink.terminals());
    }

    @Test
    void readErrorRetainsBothCloseFailuresInOrder() throws Exception {
        var work = startRead();
        var primary = new IllegalStateException("read");
        var first = new IllegalStateException("cursor");
        var second = new IllegalStateException("statement");
        read.fail(primary);
        expect("cursor.close");
        cursorClosed.fail(first);
        expect("statement.close");
        statementClosed.fail(second);
        assertSame(primary, failure(work));
        assertSame(primary, sink.failure());
        assertArrayEquals(new Throwable[] { first, second }, primary.getSuppressed());
    }

    @Test
    void readErrorRetainsLossOfOwnershipDuringCleanup() throws Exception {
        var work = startRead();
        var primary = new IllegalStateException("read");
        read.fail(primary);
        expect("cursor.close");
        transaction = newTransaction();
        cursorClosed.complete();
        assertSame(primary, failure(work));
        assertSame(primary, sink.failure());
        assertEquals(1, primary.getSuppressed().length);
        assertEquals("The owning Vert.x transaction has ended", primary.getSuppressed()[0].getMessage());
        assertTrue(calls.isEmpty(), "Must not close the statement in the new transaction");
    }

    @Test
    void cancelledCloseFailureIsVisibleOnlyOnTheWorkStage() throws Exception {
        var work = startRead();
        sink.cancel();
        read.complete(rows());
        var error = new IllegalStateException("cursor.close");
        cursorClosed.fail(error);
        statementClosed.complete();
        assertSame(error, failure(work));
        expect("cursor.close", "statement.close");
        assertEquals(0, sink.terminals());
    }

    @Test
    void transactionReplacementDuringReadDropsRowsAndCannotCloseInAnotherTransaction() throws Exception {
        var work = startRead();
        transaction = newTransaction();
        read.complete(rows(1));
        assertInstanceOf(IllegalStateException.class, failure(work));
        assertTrue(sink.awaitItems(0, Duration.ZERO).isEmpty());
        assertTrue(calls.isEmpty());
    }

    @Test
    void transactionReplacementDuringCursorClosePreventsStatementClose() throws Exception {
        var work = startRead();
        read.complete(rows());
        expect("hasMore", "cursor.close");
        transaction = newTransaction();
        cursorClosed.complete();
        assertInstanceOf(IllegalStateException.class, failure(work));
        assertTrue(calls.isEmpty());
    }

    @Test
    void emptyBatchCompletesWithoutAnotherRead() throws Exception {
        var work = startRead();
        read.complete(rows());
        cursorClosed.complete();
        statementClosed.complete();
        await(work);
        expect("hasMore", "cursor.close", "statement.close");
        assertEquals(List.of("subscribe", "request 2", "complete"), sink.events());
    }

    @Test
    void oversizedBatchResumesBeforeReadingAgain() throws Exception {
        batches.add(Future.succeededFuture(rows(5)));
        var work = startRead();
        read.complete(rows(1, 2, 3, 4));
        sink.awaitItems(2, Duration.ofSeconds(5));
        owner.runOnContext(ignored -> calls.add("paused"));
        expect("paused");
        assertEquals(2, sink.itemCount());
        assertFalse(work.toCompletableFuture().isDone());
        sink.request(3);
        expect("hasMore", "read 1", "hasMore", "cursor.close");
        cursorClosed.complete();
        statementClosed.complete();
        await(work);
        expect("statement.close");
        assertEquals(List.of(1, 2, 3, 4, 5),
                sink.awaitItems(5, Duration.ZERO).stream().map(row -> row.get(0)).toList());
        assertEquals(1, sink.terminals());
    }

    @Test
    void cancelWithBufferedRowsClosesWithoutReadingAgain() throws Exception {
        var work = startRead();
        read.complete(rows(1, 2, 3));
        sink.awaitItems(2, Duration.ofSeconds(5));
        sink.cancel();
        expect("cursor.close");
        cursorClosed.complete();
        statementClosed.complete();
        await(work);
        expect("statement.close");
        assertEquals(2, sink.itemCount());
        assertEquals(0, sink.terminals());
    }

    @Test
    void invalidDemandDuringCloseIsNotLost() throws Exception {
        var work = startRead();
        read.complete(rows());
        expect("hasMore", "cursor.close");
        sink.request(0);
        cursorClosed.complete();
        statementClosed.complete();
        assertInstanceOf(IllegalArgumentException.class, failure(work));
        assertEquals(1, sink.terminals());
        assertInstanceOf(IllegalArgumentException.class, sink.failure());
    }

    @Test
    void reentrantDemandUsesTheSameContextAndRowConversion() throws Exception {
        var values = new ArrayList<Object>();
        batches.add(Future.succeededFuture(rows(Buffer.buffer(new byte[] { 9 }))));
        prepared.complete(statement());
        cursorClosed.complete();
        statementClosed.complete();
        var work = adapter().stream("select $1", List.of(new byte[] { 42 }), 2, new Flow.Subscriber<>() {
            Flow.Subscription upstream;

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                upstream = subscription;
                upstream.request(1);
            }

            @Override
            public void onNext(ReactiveResultSet.Row item) {
                assertSame(owner, Vertx.currentContext());
                values.add(item.get(0));
                upstream.request(1);
            }

            @Override
            public void onError(Throwable error) {
                fail(error);
            }

            @Override
            public void onComplete() {
                calls.add("complete");
            }
        });
        expect("prepare", "cursor", "read 1");
        read.complete(rows(Numeric.create(7)));
        await(work);
        expect("hasMore", "read 1", "hasMore", "cursor.close", "statement.close", "complete");
        assertEquals(BigDecimal.valueOf(7), values.getFirst());
        assertArrayEquals(new byte[] { 9 }, (byte[]) values.getLast());
    }

    private CompletionStage<Void> stream() throws Exception {
        return adapter().stream("select $1", List.of(new byte[] { 42 }), 2, sink);
    }

    private CompletionStage<Void> startRead() throws Exception {
        var work = stream();
        sink.request(2);
        prepared.complete(statement());
        expect("prepare", "cursor", "read 2");
        return work;
    }

    private VertxReactiveConnection adapter() throws Exception {
        return await(CompletableFuture.supplyAsync(() -> new VertxReactiveConnection(raw(), PgDriver.INSTANCE),
                command -> owner.runOnContext(ignored -> command.run())));
    }

    private SqlConnection raw() {
        return proxy(SqlConnection.class, (p, method, args) -> switch (method.getName()) {
            case "transaction" -> transaction;
            case "databaseMetadata" -> proxy(DatabaseMetadata.class, (m, getter, unused) -> "PostgreSQL");
            case "prepare" -> {
                record("prepare");
                yield prepared.future();
            }
            case "close" -> {
                record("release");
                yield Future.succeededFuture();
            }
            default -> fail(method.getName());
        });
    }

    private PreparedStatement statement() {
        return proxy(PreparedStatement.class, (p, method, args) -> switch (method.getName()) {
            case "cursor" -> {
                record("cursor");
                assertArrayEquals(new byte[] { 42 }, ((Tuple) args[0]).getBuffer(0).getBytes());
                yield cursor();
            }
            case "close" -> {
                record("statement.close");
                yield statementClosed.future();
            }
            default -> fail(method.getName());
        });
    }

    private Cursor cursor() {
        return proxy(Cursor.class, (c, method, args) -> switch (method.getName()) {
            case "read" -> {
                record("read " + args[0]);
                yield batches.remove();
            }
            case "hasMore" -> {
                record("hasMore");
                yield !batches.isEmpty();
            }
            case "close" -> {
                record("cursor.close");
                yield cursorClosed.future();
            }
            default -> fail(method.getName());
        });
    }

    private static RowSet<Row> rows(Object... values) {
        return Stream.of(values).map(value -> proxy(Row.class, (r, m, args) -> value)).collect(RowSetImpl.COLLECTOR);
    }

    private static Transaction newTransaction() {
        return proxy(Transaction.class, (p, method, args) -> fail(method.getName()));
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, handler));
    }

    private void record(String operation) {
        assertSame(owner, Vertx.currentContext());
        calls.add(operation);
    }

    private void expect(String... operations) throws Exception {
        for (var operation : operations)
            assertEquals(operation, calls.poll(5, TimeUnit.SECONDS));
    }

    private static <T> T await(CompletionStage<T> work) throws Exception {
        return work.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static Throwable failure(CompletionStage<?> work) {
        return assertThrows(ExecutionException.class, () -> await(work)).getCause();
    }
}
