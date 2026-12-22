package io.github.flynndi.jimmer.reactive.r2dbc;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.dialect.SQLiteDialect;
import org.babyfish.jimmer.sql.dialect.TiDBDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet.Row;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

class R2dbcConnectionManagerTest implements ConnectionFactory {

    private String product = "PostgreSQL";
    private int acquired;
    private int released;
    private final ManualSubscriber<Row> sink = new ManualSubscriber<>();
    private Mono<Void> close = Mono.empty();
    private final Connection connection = (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(), new Class<?>[] { Connection.class }, (proxy, method, args) -> {
                if (!method.getName().equals("close")) {
                    throw new AssertionError(method);
                }
                return Mono.defer(() -> {
                    released++;
                    return close;
                });
            });
    private Mono<Connection> acquisition = Mono.just(connection);

    @Override
    public Mono<Connection> create() {
        acquired++;
        return acquisition;
    }

    @Override
    public ConnectionFactoryMetadata getMetadata() {
        return () -> product;
    }

    @Test
    void usesFactoryMetadataOnceAndRetainsTheDriverAcrossSubscriberContexts() {
        product = "Microsoft SQL Server";
        var manager = R2dbcReactiveConnection.manager(this);
        assertEquals(0, acquired);
        product = "unknown";
        var sql = manager.execute(c -> {
            var scoped = ((R2dbcReactiveConnection) c).withContext(Context.empty(), raw -> false);
            return completedFuture(scoped.renderSql("select ?", List.of(8), 1));
        }).toCompletableFuture().resultNow();
        assertEquals("select @P0", sql);
        assertEquals(1, acquired);
        assertEquals(1, released);
    }

    @Test
    void hiddenMetadataRequiresExplicitSelectionBeforeAcquisition() {
        product = null;
        assertThrows(IllegalArgumentException.class, () -> R2dbcReactiveConnection.manager(this));
        product = "unknown";
        assertThrows(IllegalArgumentException.class, () -> R2dbcReactiveConnection.manager(this));
        assertEquals(0, acquired);
        var manager = R2dbcReactiveConnection.manager(this, R2dbcDriver.ORACLE);
        var sql = manager.execute(c -> completedFuture(c.renderSql("select ?", List.of(8), 1)));
        assertEquals("select :P0", sql.toCompletableFuture().resultNow());
        assertEquals(1, released);
    }

    @Test
    void rejectsConflictingBuiltInDialectBeforeSqlAndReturnsTheConnection() {
        var client = ReactiveJSqlClient.newBuilder().setDialect(new MySqlDialect())
                .setEntityManager(new EntityManager(SysUser.class))
                .setConnectionManager(R2dbcReactiveConnection.manager(this)).build();
        var failure = client.findById(SysUser.class, 1L).toCompletableFuture().exceptionNow();
        assertInstanceOf(IllegalArgumentException.class, failure);
        assertTrue(failure.getMessage().contains("MySqlDialect"));
        assertEquals(1, released);
        var custom = new MySqlDialect() {
        };
        var db = new R2dbcReactiveConnection(connection, R2dbcDriver.POSTGRESQL);
        assertDoesNotThrow(() -> db.validateDialect(custom));
        assertThrows(IllegalArgumentException.class, () -> db.validateDialect(new SQLiteDialect()));
        assertThrows(IllegalArgumentException.class, () -> db.validateDialect(new TiDBDialect()));
    }

    @Test
    void failedOrEmptyAcquisitionSkipsWorkAndRelease() {
        var manager = R2dbcReactiveConnection.manager(this);
        var failure = new IllegalStateException("create");
        acquisition = Mono.error(failure);
        assertSame(failure, manager.execute(c -> fail()).toCompletableFuture().exceptionNow());
        acquisition = Mono.empty();
        var error = manager.execute(c -> fail()).toCompletableFuture().exceptionNow();
        assertEquals("Acquisition returned no connection", error.getMessage());
        assertEquals(0, released);
    }

    @Test
    void waitsForCloseAndPropagatesFailureWithoutRetrying() {
        var pending = new CompletableFuture<Void>();
        close = Mono.fromFuture(pending);
        var result = R2dbcReactiveConnection.manager(this).execute(c -> completedFuture(1)).toCompletableFuture();
        assertFalse(result.isDone());
        var failure = new IllegalStateException("close");
        pending.completeExceptionally(failure);
        assertSame(failure, result.exceptionNow());
        assertEquals(1, acquired);
        assertEquals(1, released);
    }

    @Test
    void explicitConnectionRemainsCallerOwned() {
        var existing = new R2dbcReactiveConnection(connection, R2dbcDriver.POSTGRESQL);
        var result = R2dbcReactiveConnection.manager(this).execute(existing, CompletableFuture::completedFuture);
        assertSame(existing, result.toCompletableFuture().resultNow());
        assertEquals(0, acquired);
        assertEquals(0, released);
    }

    @Test
    void earlyCancellationAndInvalidDemandNeverSubscribeOrValidate() throws Exception {
        var rows = Flux.<Row> defer(() -> fail("unexpected SQL"));
        var validation = Mono.<Void> defer(() -> fail("unexpected remote validation"));
        var cancelled = new R2dbcRowStream(rows, sink, error -> validation).subscribe();
        sink.cancel();
        sink.request(1);
        assertNull(cancelled.toCompletableFuture().resultNow());
        assertEquals(0, sink.terminals());
        var invalid = new R2dbcRowStream(rows, sink, error -> validation).subscribe();
        sink.request(0);
        assertInstanceOf(IllegalArgumentException.class, invalid.toCompletableFuture().exceptionNow());
        assertEquals(1, sink.terminals());
    }

    @Test
    void aBrokenOnSubscribeCannotLeaveSqlRunning() {
        var error = new IllegalStateException("broken subscriber");
        var subscriber = new Flow.Subscriber<Row>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.request(1);
                throw error;
            }

            @Override
            public void onNext(Row row) {
                fail();
            }

            @Override
            public void onComplete() {
                fail();
            }

            @Override
            public void onError(Throwable failure) {
                fail();
            }
        };
        var executions = new ArrayList<Integer>();
        var rows = Flux.<Row> never().doOnSubscribe(s -> executions.add(1));
        var work = new R2dbcRowStream(rows, subscriber, cause -> Mono.empty()).subscribe();
        assertSame(error, work.toCompletableFuture().exceptionNow());
        assertTrue(executions.isEmpty());
    }

    @Test
    void cancellationDuringSubscribeWaitsForRegistrationAndValidationBeforeRelease() throws Exception {
        var entered = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        var validated = new CompletableFuture<Void>();
        var events = new ArrayList<String>();
        var rows = Flux.<Row> create(emitter -> {
            entered.complete(null);
            resume.orTimeout(5, TimeUnit.SECONDS).join();
            events.add("execute");
            emitter.onCancel(() -> events.add("cancel"));
        });
        var cleanup = Mono.defer(() -> {
            events.add("validate");
            return Mono.fromFuture(validated);
        });
        close = Mono.fromRunnable(() -> events.add("release"));
        var manager = R2dbcReactiveConnection.manager(this);
        var work = manager.execute(db -> new R2dbcRowStream(rows, sink, error -> cleanup).subscribe()).toCompletableFuture();
        var first = CompletableFuture.runAsync(() -> {
            try {
                sink.request(1);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        });
        entered.get(5, TimeUnit.SECONDS);
        sink.request(2);
        sink.cancel();
        assertTrue(events.isEmpty());
        assertFalse(work.isDone());
        resume.complete(null);
        first.get(5, TimeUnit.SECONDS);
        assertEquals(List.of("execute", "cancel", "validate"), events);
        assertFalse(work.isDone());
        validated.complete(null);
        work.get(5, TimeUnit.SECONDS);
        assertEquals(List.of("execute", "cancel", "validate", "release"), events);
        assertEquals(0, sink.terminals());
    }

    @Test
    void cancellationFailureOnlyReachesTheWorkStage() throws Exception {
        var failure = new IllegalStateException("validate");
        var requests = new ArrayList<Long>();
        var rows = Flux.<Row> never().doOnRequest(requests::add);
        var work = new R2dbcRowStream(rows, sink, error -> Mono.error(failure)).subscribe();
        sink.request(2);
        sink.cancel();
        sink.cancel();
        sink.request(1);
        assertEquals(List.of(2L), requests);
        assertSame(failure, work.toCompletableFuture().exceptionNow());
        assertEquals(0, sink.terminals());
    }
}
