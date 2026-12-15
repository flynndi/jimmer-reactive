package io.github.flynndi.jimmer.reactive.r2dbc.oracle;

import static io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport.await;
import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.*;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

class OracleSubscriptionTest {

    @Test
    void connectionAndFirstQueryYieldToTheSubscriberAndCancelDrainsBeforeClose() throws Exception {
        var loop = Schedulers.newSingle("oracle-subscriber");
        var connect = new CompletableFuture<Void>();
        var query = new CompletableFuture<Void>();
        var gate = new AtomicReference<>(connect);
        try (var io = Executors.newCachedThreadPool()) {
            // Hold the driver's own asynchronous callbacks without sleeping on a database or a worker.
            Executor driver = task -> gate.get().thenRunAsync(task, io);
            var options = ConnectionFactoryOptions.parse("r2dbc:" + NativeDatabases.ORACLE_R2DBC).mutate()
                    .option(Option.<Executor> valueOf("oracle.r2dbc.executor"), driver).build();
            var factory = ConnectionFactories.get(options);
            var raw = new AtomicReference<Connection>();
            var issued = new CompletableFuture<CompletionStage<ReactiveResultSet>>();
            var closing = new CompletableFuture<CompletionStage<Void>>();
            var manager = ReactiveConnectionManager.of(
                    () -> Mono.from(factory.create()).doOnNext(raw::set).map(R2dbcReactiveConnection::new).toFuture(),
                    db -> {
                        var closed = Mono.from(raw.get().close()).toFuture();
                        closing.complete(closed);
                        return closed;
                    });
            try {
                var started = Mono.fromCallable(() -> {
                    assertTrue(Schedulers.isInNonBlockingThread());
                    return manager.execute(db -> {
                        gate.set(query);
                        var rows = db.select("select 1 from dual", List.of());
                        issued.complete(rows);
                        return rows;
                    }).toCompletableFuture();
                }).subscribeOn(loop).toFuture();
                var operation = await(started);
                assertFalse(operation.isDone());
                connect.complete(null);
                var rows = await(issued);
                assertTrue(await(Mono.fromCallable(() -> operation.cancel(false)).subscribeOn(loop).toFuture()));
                assertFalse(closing.isDone());
                query.complete(null);
                assertEquals(BigDecimal.ONE, await(rows).rows().getFirst().get(0));
                await(await(closing));
            } finally {
                connect.complete(null);
                query.complete(null);
            }
        } finally {
            loop.dispose();
        }
    }
}
