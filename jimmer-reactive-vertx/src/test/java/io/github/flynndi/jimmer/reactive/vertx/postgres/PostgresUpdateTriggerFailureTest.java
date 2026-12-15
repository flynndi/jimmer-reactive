package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreTable;
import io.vertx.core.Future;
import io.vertx.pgclient.PgException;

class PostgresUpdateTriggerFailureTest extends PostgresSaveSupport {

    @Test
    void failedWriteDoesNotRereadOrDeliverAnEvent() throws Exception {
        await(observer.query("alter table store add check (name <> 'updated')").execute());
        await(observer.query("insert into store(name) values ('original')").execute());
        var client = client(false);
        var delivered = new AtomicInteger();
        client.getTriggers().addEntityListener(Store.class, event -> delivered.incrementAndGet());
        var transaction = pool.withTransaction(writer -> Future.fromCompletionStage(
                client.withConnection(new VertxReactiveConnection(writer), this::update)));
        assertInstanceOf(PgException.class, assertThrows(ExecutionException.class, () -> await(transaction)).getCause());
        assertEquals(1, statements.size());
        assertEquals(0, delivered.get());
    }

    @Test
    void failedRereadDoesNotPublishEventsAndAllowsOuterRollback() throws Exception {
        await(observer.query("insert into store(name) values ('original')").execute());
        var failure = new IllegalStateException("new snapshot failed");
        var reads = new AtomicInteger();
        var client = clientBuilder(false)
                .setExecutor((connection, sql, args) -> reads.incrementAndGet() == 2 ? CompletableFuture.failedFuture(failure)
                        : ReactiveExecutor.DEFAULT.select(connection, sql, args))
                .build();
        var delivered = new AtomicInteger();
        client.getTriggers().addEntityListener(Store.class, event -> delivered.incrementAndGet());
        var transaction = pool.withTransaction(writer -> Future.fromCompletionStage(
                client.withConnection(new VertxReactiveConnection(writer), this::update)));
        assertSame(failure, assertThrows(ExecutionException.class, () -> await(transaction)).getCause());
        assertEquals(0, delivered.get());
        assertEquals("original", await(observer.query("select name from store").execute()).iterator().next().getString(0));
    }

    @Test
    void cancellationWhileRereadingSkipsListenerDelivery() throws Exception {
        await(observer.query("insert into store(name) values ('original')").execute());
        var reads = new AtomicInteger();
        var ready = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var client = clientBuilder(false).setExecutor((c, sql, args) -> {
            var rows = ReactiveExecutor.DEFAULT.select(c, sql, args);
            if (reads.incrementAndGet() == 2) {
                return rows.thenCompose(result -> {
                    ready.complete(null);
                    return release.thenApply(ignored -> result);
                });
            }
            return rows;
        }).build();
        var delivered = new AtomicInteger();
        client.getTriggers().addEntityListener(Store.class, event -> delivered.incrementAndGet());
        var writer = await(pool.getConnection());
        try {
            var tx = await(writer.begin());
            try {
                var drained = new CompletableFuture<Throwable>();
                var scope = client.withConnection(new VertxReactiveConnection(writer),
                        bound -> update(bound).whenComplete((count, error) -> drained.complete(error)));
                await(ready);
                assertTrue(scope.toCompletableFuture().cancel(false));
                release.complete(null);
                assertInstanceOf(CancellationException.class, await(drained));
                assertEquals(0, delivered.get());
            } finally {
                release.complete(null);
                await(tx.rollback());
            }
        } finally {
            await(writer.close());
        }
    }

    private CompletionStage<Integer> update(ReactiveJSqlClient bound) {
        return bound.createUpdate(StoreTable.$).set(StoreTable.$.name(), "updated").execute();
    }
}
