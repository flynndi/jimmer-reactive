package io.github.flynndi.jimmer.reactive.spring.transaction;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.reactive.TransactionalOperator;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.WarmCache;
import io.github.flynndi.jimmer.reactive.spring.support.RecordingConnection;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import io.r2dbc.spi.Result;
import io.r2dbc.spi.Statement;
import io.r2dbc.spi.ValidationDepth;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

class SpringConnectionManagerTest implements ConnectionFactory {

    private final List<String> events = new ArrayList<>();
    private final CompletableFuture<Connection> acquired = new CompletableFuture<>();
    private final CompletableFuture<Boolean> validated = new CompletableFuture<>();
    private boolean inTransaction;
    private boolean holdRead;
    private final IllegalArgumentException failure = new IllegalArgumentException("statement");
    private final Connection connection = (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(), new Class<?>[] { Connection.class },
            (proxy, method, args) -> switch (method.getName()) {
                case "close" -> Mono.deferContextual(ctx -> {
                    events.add("close " + ctx.get("request"));
                    return Mono.empty();
                });
                case "createStatement" -> statement();
                case "isAutoCommit" -> !inTransaction;
                case "beginTransaction", "commitTransaction", "rollbackTransaction" -> Mono.fromRunnable(() -> {
                    events.add(method.getName());
                    inTransaction = method.getName().equals("beginTransaction");
                });
                case "validate" -> Mono.deferContextual(ctx -> {
                    assertEquals(ValidationDepth.REMOTE, args[0]);
                    events.add("validate " + ctx.get("request"));
                    return Mono.fromFuture(validated);
                });
                default -> throw new AssertionError(method);
            });

    private Statement statement() {
        return (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[] { Statement.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "bind", "fetchSize" -> proxy;
                    case "execute" -> Mono.deferContextual(ctx -> {
                        events.add("execute " + ctx.get("request"));
                        return Mono.just(result());
                    });
                    default -> throw new AssertionError(method);
                });
    }

    private Result result() {
        return (Result) Proxy.newProxyInstance(Result.class.getClassLoader(), new Class<?>[] { Result.class },
                (proxy, method, args) -> Mono.deferContextual(ctx -> {
                    events.add(method.getName() + " " + ctx.get("request"));
                    if (method.getName().equals("getRowsUpdated"))
                        return Mono.just(1L);
                    return holdRead ? Mono.never().doOnCancel(() -> events.add("cancel")) : Mono.error(failure);
                }));
    }

    @Override
    public Mono<Connection> create() {
        return Mono.deferContextual(ctx -> {
            events.add("acquire " + ctx.get("request"));
            return Mono.fromFuture(acquired);
        });
    }

    @Override
    public ConnectionFactoryMetadata getMetadata() {
        return () -> "PostgreSQL";
    }

    @Test
    void poolMetadataDoesNotRequireALease() {
        var pool = new ConnectionPool(ConnectionPoolConfiguration.builder(this).initialSize(0).build());
        try {
            assertEquals(R2dbcDriver.POSTGRESQL, R2dbcDriver.from(pool));
            assertTrue(events.isEmpty());
        } finally {
            pool.dispose();
        }
    }

    @Test
    void subscriptionOwnsTheContextAndKeepsTheCoreCacheAndZeroLimit() {
        var original = new RecordingConnection();
        var cache = new WarmCache();
        var core = original.builder(TreeNode.class).setCacheFactory(cache).build();
        var client = ReactorJSqlClient.create(this, core);
        var read = client.findById(TreeNodeFetcher.$.name(), 1L);
        var node = TreeNodeTable.$;
        StepVerifier.create(client.execute(sql -> sql.createQuery(node).select(node.id()).limit(0).execute()))
                .expectNext(List.of()).verifyComplete();
        assertTrue(events.isEmpty());

        acquired.complete(connection);
        StepVerifier.create(read.contextWrite(Context.of("request", "a")))
                .assertNext(row -> assertEquals("cached", row.name())).verifyComplete();
        assertEquals(1, cache.reads);
        assertEquals(List.of("acquire a", "close a"), events);
        var failing = client.execute(sql -> sql.createQuery(node).select(node.id()).execute());
        for (String id : List.of("b", "c")) {
            StepVerifier.create(failing.contextWrite(Context.of("request", id)))
                    .expectErrorMatches(error -> error == failure).verify();
        }
        assertEquals(List.of("acquire a", "close a", "acquire b", "execute b", "map b", "close b",
                "acquire c", "execute c", "map c", "close c"), events);
        assertEquals(0, original.borrows);
    }

    @Test
    void updateCountSeesTheSameContextAsStatementExecution() {
        acquired.complete(connection);
        var client = ReactorJSqlClient.create(this, new RecordingConnection().builder(TreeNode.class).build());
        var node = TreeNodeTable.$;
        var update = client.execute(sql -> sql.createUpdate(node).set(node.name(), "updated")
                .where(node.id().eq(1L)).execute());
        StepVerifier.create(update.contextWrite(Context.of("request", "u"))).expectNext(1).verifyComplete();
        assertEquals(List.of("acquire u", "execute u", "getRowsUpdated u", "close u"), events);
    }

    @Test
    void explicitConnectionUsesTheInnerSubscriberWithoutAcquisitionOrRelease() {
        var client = ReactorJSqlClient.create(this, new RecordingConnection().builder(TreeNode.class).build());
        var read = client.withConnection(new R2dbcReactiveConnection(connection, R2dbcDriver.POSTGRESQL),
                bound -> bound.findById(TreeNode.class, 1L).contextWrite(Context.of("request", "inner")));
        StepVerifier.create(read.contextWrite(Context.of("request", "outer")))
                .expectErrorMatches(error -> error == failure).verify();
        assertEquals(List.of("execute inner", "map inner"), events);
    }

    @Test
    void cancellationWaitsForBothManagedAndExplicitConnectionWork() {
        acquired.complete(connection);
        var managed = new CompletableFuture<Void>();
        var explicit = new CompletableFuture<Void>();
        var tx = TransactionalOperator.create(new R2dbcTransactionManager(this));
        var manager = SpringConnectionManager.forFactory(this);
        var work = manager.flatMap(first -> {
            first.execute(db -> managed);
            return manager.flatMap(second -> {
                second.execute(new R2dbcReactiveConnection(connection, R2dbcDriver.POSTGRESQL), db -> explicit);
                assertEquals(1, first.transactionContext().getSynchronizations().size());
                return Mono.<Void> never();
            });
        });
        var result = tx.transactional(work).contextWrite(Context.of("request", "both")).toFuture();
        assertTrue(result.cancel(false));
        managed.complete(null);
        assertTrue(inTransaction);
        explicit.complete(null);
        assertEquals(List.of("acquire both", "beginTransaction", "rollbackTransaction", "close both"), events);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void streamRollbackAndReleaseWaitForDriverCleanup(boolean cancel) {
        acquired.complete(connection);
        holdRead = cancel;
        var tx = TransactionalOperator.create(new R2dbcTransactionManager(this));
        var client = ReactorJSqlClient.create(this, new RecordingConnection().builder(TreeNode.class).build());
        var rows = client.createQuery(TreeNodeTable.$).select(TreeNodeTable.$.id()).stream(2);
        var result = tx.transactional(rows).collectList().contextWrite(Context.of("request", "s")).toFuture();

        var expected = new ArrayList<>(List.of("acquire s", "beginTransaction", "execute s", "map s"));
        if (cancel) {
            assertTrue(result.cancel(false));
            expected.add("cancel");
        } else {
            assertFalse(result.isDone(), "The mapping failure must wait for cleanup");
        }
        expected.add("validate s");
        assertEquals(expected, events);
        assertTrue(inTransaction);

        assertTrue(validated.complete(true));
        expected.addAll(List.of("rollbackTransaction", "close s"));
        assertEquals(expected, events);
        if (cancel)
            assertTrue(result.isCancelled());
        else
            assertSame(failure, result.exceptionNow());
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void lateArrivalAfterCancellationIsReleasedOnceWithoutSql(boolean stream) {
        var client = ReactorJSqlClient.create(this, new RecordingConnection().builder(TreeNode.class).build());
        Mono<?> read = stream ? client.createQuery(TreeNodeTable.$).select(TreeNodeTable.$.id()).stream().collectList()
                : client.findOneById(TreeNode.class, 1L);
        var pending = read.contextWrite(Context.of("request", "late")).toFuture();
        assertEquals(List.of("acquire late"), events);
        assertTrue(pending.cancel(false));
        assertTrue(acquired.complete(connection));
        assertEquals(List.of("acquire late", "close late"), events);
    }
}
