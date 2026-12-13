package io.github.flynndi.jimmer.reactive.quarkus.it;

import static io.github.flynndi.jimmer.reactive.quarkus.it.BookTestSupport.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Tuple;

@QuarkusTest
@TestProfile(TransactionCancellationTest.SingleConnection.class)
class TransactionCancellationTest extends TransactionRowsTestSupport {

    public static class SingleConnection extends Strict {
        @Override
        public Map<String, String> getConfigOverrides() {
            var config = new HashMap<>(super.getConfigOverrides());
            config.put("quarkus.datasource.reactive.max-size", "1");
            config.put("quarkus.datasource.\"observer\".db-kind", "postgresql");
            config.put("quarkus.datasource.\"observer\".reactive.url", "${quarkus.datasource.reactive.url}");
            config.put("quarkus.datasource.\"observer\".username", "${quarkus.datasource.username:}");
            config.put("quarkus.datasource.\"observer\".password", "${quarkus.datasource.password:}");
            config.put("quarkus.jimmer-reactive.\"observer\".active", "false");
            return config;
        }
    }

    @Inject
    @ReactiveDataSource("observer")
    Pool observationPool;
    @Inject
    TransactionTestSupport.Boundary boundary;
    @Inject
    MutinyJSqlClient sql;

    @Override
    Pool observerPool() {
        return observationPool;
    }

    @Test
    void cancellingAfterTwoWritesRollsBackBoth() throws Exception {
        var context = safeContext(vertx);
        int pid = applicationPid();
        var waiting = new CompletableFuture<Void>();
        var pending = start(context, () -> insert(sql, 1L).chain(() -> insert(sql, 2L))
                .chain(() -> Uni.createFrom().<Void> nothing().onSubscription().invoke(() -> waiting.complete(null))));
        try {
            await(CompletableFuture.anyOf(waiting, pending));
            assertFalse(pending.isDone());
            assertEquals(List.of(), ids());
        } finally {
            cancel(context, pending);
        }
        assertPoolReusable(context, pid);
    }

    @Test
    void cancellingDuringALockedInsertDrainsOnlyTheSubmittedStatement() throws Exception {
        var context = safeContext(vertx);
        int pid = applicationPid();
        // Sequence increments survive rollback and reveal every INSERT that reached row execution.
        await(observer.query("alter table " + schema + ".jr_tx_entry add column attempt bigserial")
                .execute().toCompletionStage());
        var followup = new AtomicBoolean();
        var lock = await(observer.begin().toCompletionStage());
        try {
            await(observer.query("lock table " + schema + ".jr_tx_entry in share mode").execute().toCompletionStage());
            var pending = start(context, () -> insert(sql, 1L).chain(() -> {
                followup.set(true);
                return insert(sql, 2L);
            }));
            try {
                assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                    while (!blockedByObserver(pid)) {
                        if (pending.isDone())
                            await(pending);
                        Thread.sleep(10);
                    }
                });
            } finally {
                cancel(context, pending);
            }
            assertTrue(blockedByObserver(pid), "The Vert.x PostgreSQL driver still has an in-flight statement");
        } finally {
            await(lock.rollback().toCompletionStage());
        }

        // Waiting for the size-one pool establishes that framework cleanup has finished at the database.
        assertEquals(pid, applicationPid());
        var sequence = await(observer.query("select is_called, last_value from " + schema + ".jr_tx_entry_attempt_seq")
                .execute().toCompletionStage()).iterator().next();
        assertTrue(sequence.getBoolean(0), "The in-flight INSERT ran after the lock was released");
        assertEquals(1L, sequence.getLong(1), "The second INSERT must never reach PostgreSQL");
        assertPoolReusable(context, pid);
        assertFalse(followup.get(), "The follow-up application continuation was invoked");
    }

    private CompletableFuture<Void> start(Context context, Supplier<Uni<Void>> work) throws Exception {
        return await(onContext(context, () -> Uni.createFrom().item(boundary.run(work).subscribeAsCompletionStage())));
    }

    private void cancel(Context context, CompletableFuture<?> pending) throws Exception {
        await(onContext(context, () -> {
            assertTrue(pending.cancel(false));
            return Uni.createFrom().voidItem();
        }));
    }

    private boolean blockedByObserver(int pid) throws Exception {
        return await(observer.preparedQuery("select pg_backend_pid() = any(pg_blocking_pids($1))")
                .execute(Tuple.of(pid)).toCompletionStage()).iterator().next().getBoolean(0);
    }

    private int applicationPid() throws Exception {
        return await(pool.query("select pg_backend_pid()").execute().toCompletionStage()).iterator().next().getInteger(0);
    }

    private void assertPoolReusable(Context context, int pid) throws Exception {
        assertEquals(pid, applicationPid());
        assertEquals(List.of(), ids());
        await(onContext(context, () -> boundary.run(() -> insert(sql, 3L))));
        assertEquals(List.of(3L), ids());
    }
}
