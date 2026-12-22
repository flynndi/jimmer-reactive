package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.ast.Expression;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.fixture.TxEntryTable;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.TrackedPgPool;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextPool;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Tuple;

@QuarkusTest
@TestProfile(TransactionCancellationTest.SingleConnection.class)
class TransactionCancellationTest extends TransactionRowsTestSupport {

    public static class SingleConnection extends Strict {
        @Produces
        @Singleton
        TrackedPgPool trace() {
            return new TrackedPgPool();
        }

        @Override
        public Map<String, String> getConfigOverrides() {
            var config = new HashMap<>(super.getConfigOverrides());
            config.put("quarkus.datasource.<default>.reactive.max-size", "1");
            config.put("quarkus.datasource.\"observer\".db-kind", "postgresql");
            config.put("quarkus.datasource.\"observer\".reactive.url", "${quarkus.datasource.<default>.reactive.url}");
            config.put("quarkus.datasource.\"observer\".username", "${quarkus.datasource.<default>.username:}");
            config.put("quarkus.datasource.\"observer\".password", "${quarkus.datasource.<default>.password:}");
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
    @Inject
    TrackedPgPool trace;

    @Override
    Pool observerPool() {
        return observationPool;
    }

    private Multi<Long> rows() {
        var entry = TxEntryTable.$;
        return sql.createQuery(entry).orderBy(entry.id()).select(entry.id()).stream(2);
    }

    private int seed() throws Exception {
        await(observer.query("insert into " + schema + ".jr_tx_entry select generate_series(1, 8)")
                .execute().toCompletionStage());
        trace.events.clear();
        return applicationPid();
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void workerDemandUsesTheSubscriptionContextAndReachesTheCursor(boolean mapped) throws Exception {
        int pid = seed();
        var owner = safeContext(vertx);
        var sink = new ManualSubscriber<Long>();
        var source = rows();
        var stream = mapped ? source.map(n -> {
            assertSame(owner, Vertx.currentContext());
            return n + 10;
        }) : source;
        var gate = new CompletableFuture<Void>();
        var pending = start(owner, () -> {
            stream.subscribe(sink);
            return Uni.createFrom().completionStage(gate);
        });
        try {
            assertTrue(trace.events.isEmpty(), trace.events::toString);
            assertNull(Vertx.currentContext());
            sink.request(2);
            var timeout = Duration.ofSeconds(5);
            assertEquals(mapped ? List.of(11L, 12L) : List.of(1L, 2L), sink.awaitItems(2, timeout));
            assertEquals(List.of("borrow", "read 2"), trace.events);
            sink.request(1);
            assertEquals(mapped ? 13L : 3L, sink.awaitItems(3, timeout).getLast());
            sink.cancel();
            await(trace.statementClosed);
            assertEquals(List.of("borrow", "read 2", "read 1", "cursor closed", "statement closed"), trace.events);
            assertEquals(0, sink.terminals());
        } finally {
            sink.cancel();
            owner.runOnContext(ignored -> gate.complete(null));
            await(pending);
        }
        assertDrained(pid);
    }

    @Test
    void takingThreeRowsCommitsAndReleasesThePortalAndStatement() throws Exception {
        int pid = seed();
        var work = onContext(safeContext(vertx), () -> boundary.run(() -> insert(sql, 9L)
                .chain(() -> rows().onCancellation().invoke(() -> trace.events.add("stream cancelled"))
                        .select().first(3).collect().asList())));
        assertEquals(List.of(1L, 2L, 3L), await(work));
        assertDrained(pid);
        assertEquals(List.of("borrow", "read 2", "read 2", "stream cancelled", "cursor closed", "statement closed",
                "commit", "close", "release", "reused"), trace.events);
        assertTrue(ids().contains(9L));
    }

    @Test
    void cancellingTheOuterUniWhilePausedRollsBack() throws Exception {
        int pid = seed();
        var owner = safeContext(vertx);
        var paused = new CompletableFuture<Void>();
        var pending = start(owner, () -> insert(sql, 9L).chain(() -> rows()
                .onCancellation().invoke(() -> trace.events.add("stream cancelled"))
                .onItem().call(id -> {
                    paused.complete(null);
                    return Uni.createFrom().nothing();
                }).collect().asList().replaceWithVoid()));
        try {
            await(CompletableFuture.anyOf(paused, pending));
            assertFalse(pending.isDone());
        } finally {
            cancel(owner, pending);
        }
        assertDrained(pid);
        assertCancelled();
        assertFalse(ids().contains(9L));
    }

    @Test
    void cancellingDuringAReadWaitsForTheCallbackBeforeReturningTheConnection() throws Exception {
        int pid = seed();
        int released = trace.releases.get();
        var owner = safeContext(vertx);
        var delivered = new AtomicBoolean();
        var completed = new AtomicBoolean();
        var lock = await(observer.begin().toCompletionStage());
        try {
            await(observer.query("select pg_advisory_xact_lock(" + pid + ")").execute().toCompletionStage());
            var blocked = sql.createQuery(TxEntryTable.$).select(Expression.numeric().sql(Long.class,
                    "(select 1::bigint from pg_advisory_xact_lock(" + pid + "))")).stream(1);
            var pending = start(owner, () -> insert(sql, 9L).chain(() -> blocked
                    .onCancellation().invoke(() -> trace.events.add("stream cancelled"))
                    .invoke(id -> delivered.set(true)).collect().asList()
                    .invoke(items -> completed.set(true)).replaceWithVoid()));
            try {
                awaitBlocked(pid, pending);
            } finally {
                cancel(owner, pending);
            }
            assertEquals(released, trace.releases.get());
            assertTrue(blockedByObserver(pid));
        } finally {
            await(lock.rollback().toCompletionStage());
        }
        assertDrained(pid);
        assertCancelled();
        assertFalse(ids().contains(9L));
        assertFalse(delivered.get());
        assertFalse(completed.get());
        await(onContext(owner, () -> boundary.run(() -> insert(sql, 10L))));
        assertTrue(ids().contains(10L));
    }

    private void assertCancelled() {
        assertEquals(List.of("borrow", "read 1", "cancel Uni", "cursor closed", "statement closed", "close", "rollback",
                "release", "stream cancelled", "reused"), trace.events);
    }

    private void assertDrained(int pid) throws Exception {
        var state = await(pool.preparedQuery("""
                select pg_backend_pid(), (select count(*) from pg_cursors where statement = $1),
                    (select count(*) from pg_prepared_statements where statement = $1)
                """).execute(Tuple.of(trace.streamSql)).toCompletionStage()).iterator().next();
        trace.events.add("reused");
        assertEquals(pid, state.getInteger(0));
        assertEquals(0L, state.getLong(1), trace.events::toString);
        assertEquals(0L, state.getLong(2), trace.events::toString);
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
    void cancellationWhileReturningToTheOwnerPreventsDriverSubmission() throws Exception {
        var owner = safeContext(vertx);
        var other = VertxContext.createNewDuplicatedContext(owner);
        var manager = VertxReactiveConnection.manager(new TransactionalContextPool(pool));
        var borrowed = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        var drained = new CompletableFuture<Throwable>();
        String insert = "insert into " + schema + ".jr_tx_entry values (7)";
        var error = await(onContext(owner, () -> boundary.run(() -> {
            var work = manager.execute(connection -> {
                borrowed.complete(null);
                return resume.thenCompose(ignored -> connection.update(insert, List.of()))
                        .whenComplete((count, failure) -> drained.complete(failure));
            });
            return Uni.createFrom().completionStage(borrowed.thenCompose(ignored -> onContext(other, () -> {
                // Both contexts share one event loop. The queued statement cannot run until this turn returns.
                resume.complete(null);
                assertTrue(work.toCompletableFuture().cancel(false));
                return Uni.createFrom().completionStage(drained);
            })));
        })));
        assertFalse(trace.statements.contains(insert), "The queued INSERT reached the driver");
        assertNotNull(error);
        assertInstanceOf(CancellationException.class, error.getCause());
        assertEquals(List.of(), ids());
    }

    @Test
    void cancellingDuringALockedInsertDrainsOnlyTheSubmittedStatement() throws Exception {
        var context = safeContext(vertx);
        int pid = applicationPid();
        // Sequence increments survive rollback and reveal every INSERT that reached row execution.
        await(observer.query("alter table " + schema + ".jr_tx_entry add column attempt bigserial")
                .execute().toCompletionStage());
        int released = trace.releases.get();
        var followup = new AtomicBoolean();
        var lock = await(observer.begin().toCompletionStage());
        try {
            await(observer.query("lock table " + schema + ".jr_tx_entry in share mode").execute().toCompletionStage());
            var pending = start(context, () -> insert(sql, 1L).chain(() -> {
                followup.set(true);
                return insert(sql, 2L);
            }));
            try {
                awaitBlocked(pid, pending);
            } finally {
                cancel(context, pending);
            }
            assertEquals(released, trace.releases.get(), "The connection still has work in flight");
            assertTrue(blockedByObserver(pid), "The Vert.x PostgreSQL driver still has an in-flight statement");
        } finally {
            await(lock.rollback().toCompletionStage());
        }

        // Waiting for the size-one pool establishes that framework cleanup has finished at the database.
        assertEquals(pid, applicationPid());
        assertEquals(released + 1, trace.releases.get(), "Quarkus releases the cancelled transaction once");
        assertEquals(trace.releases.get(), trace.closeRequests.get());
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
            trace.events.add("cancel Uni");
            assertTrue(pending.cancel(false));
            return Uni.createFrom().voidItem();
        }));
    }

    private void awaitBlocked(int pid, CompletableFuture<?> pending) {
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            while (!blockedByObserver(pid)) {
                if (pending.isDone())
                    await(pending);
                Thread.sleep(10);
            }
        });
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
