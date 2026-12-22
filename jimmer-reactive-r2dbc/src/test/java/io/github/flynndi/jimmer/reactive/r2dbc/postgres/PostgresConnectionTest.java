package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.r2dbc.spi.R2dbcException;
import reactor.core.publisher.Mono;

class PostgresConnectionTest extends PostgresTestSupport {

    @Test
    void bindsEachOccurrenceByIndexAndPreservesNullTypeThroughCustomExecutor() throws Exception {
        var id = UUID.randomUUID();
        var prop = ImmutableType.get(SysUser.class).getIdProp();
        var executor = new R2dbcReactiveExecutor((c, sql, args) -> {
            assertEquals("select $1, $2, $3, $4, $5, $6 is null", sql);
            return ReactiveExecutor.DEFAULT.select(c, sql, args);
        });
        var sql = db.renderSql("select ?, ?, ?, ?, ?, ? is null", List.of(8, 11, 14, 17, 20, 23), 6);
        var result = await(executor.select(db, sql, List.of(
                new DbLiteral.DbValue(prop, 42L, true), "same", id, "same",
                new DbLiteral.DbNull(String.class), new DbLiteral.DbNull(long.class))));
        var row = result.rows().getFirst();
        assertEquals(42L, row.get(0));
        assertEquals("same", row.get(1));
        assertEquals(id, row.get(2));
        assertEquals("same", row.get(3));
        assertNull(row.get(4));
        assertEquals(true, row.get(5));
    }

    @Test
    void usesTheSameDriverTypesForTemporalNulls() throws Exception {
        var row = await(R2dbcReactiveExecutor.INSTANCE.select(db,
                "select pg_typeof($1)::text, pg_typeof($2)::text, pg_typeof($3)::text", List.of(
                        new DbLiteral.DbNull(java.sql.Date.class), new DbLiteral.DbNull(java.sql.Time.class),
                        new DbLiteral.DbNull(java.sql.Timestamp.class))))
                .rows().getFirst();
        assertEquals("date", row.get(0));
        assertEquals("time without time zone", row.get(1));
        assertEquals("timestamp without time zone", row.get(2));
    }

    @Test
    void postgresInfersBareNullsForCacheLogAndMarkerReplacement() throws Exception {
        var cache = new ReactiveTransactionCacheOperator("pg_temp", 1, () -> completedFuture(null));
        var type = ImmutableType.get(SysUser.class);
        assertFalse(db.isTransactionActive());
        await(Mono.from(connection.beginTransaction()).toFuture());
        try {
            assertTrue(db.isTransactionActive());
            await(cache.initialize(db));
            await(cache.deleteAll(db, type, List.of(1L), null));
            await(cache.recordChanges(db, () -> false, changes -> {
                changes.accept(type.getIdProp(), 2L);
                return completedFuture(1);
            }));
            var rows = await(db.select("select keys_json, property_name, reason from pg_temp." +
                    ReactiveTransactionCacheOperator.TABLE_NAME + " order by id", List.of())).rows();
            assertEquals(List.of("[1]", "[2]"), rows.stream().map(row -> row.get(0)).toList());
            for (var row : rows) {
                assertNull(row.get(1));
                assertNull(row.get(2));
            }
        } finally {
            await(Mono.from(connection.rollbackTransaction()).toFuture());
        }
        assertFalse(db.isTransactionActive());
    }

    @Test
    void rowsSurviveReleaseAndPreserveDuplicateColumnsAndNullsAcrossResults() throws Exception {
        var manager = R2dbcReactiveConnection.manager(factory);
        var result = await(manager.execute(db -> db.select("""
                select 1 as n, null::integer as n, decode('0102', 'hex') as bytes;
                select 2 where false;
                select 3, 'true'::json, 'null'::jsonb
                """, List.of())));
        assertEquals(2, result.rows().size());
        var first = result.rows().getFirst();
        assertEquals(1, first.get(0));
        assertNull(first.get(1));
        assertArrayEquals(new byte[] { 1, 2 }, assertInstanceOf(byte[].class, first.get(2)));
        var last = result.rows().getLast();
        assertEquals(3, last.get(0));
        assertEquals("true", last.get(1));
        assertEquals("null", last.get(2));
        var empty = await(manager.execute(db -> db.select("select 1 where false", List.of())));
        assertTrue(empty.rows().isEmpty());
    }

    @Test
    void streamingKeepsTypedNullsAndDetachesEachRowBeforeCompletion() throws Exception {
        await(Mono.from(connection.beginTransaction()).toFuture());
        var sink = new ManualSubscriber<ReactiveResultSet.Row>();
        try (AutoCloseable rollback = () -> await(Mono.from(connection.rollbackTransaction()).toFuture())) {
            var work = R2dbcReactiveExecutor.INSTANCE.stream(db,
                    "select pg_typeof($1)::text, $1, decode('0102','hex'), 'true'::jsonb, n from generate_series(1,3) n",
                    List.of(new DbLiteral.DbNull(long.class)), 2, sink);
            sink.request(1);
            assertEquals(1, sink.awaitItems(1, Duration.ofSeconds(10)).size());
            assertFalse(work.toCompletableFuture().isDone());
            sink.request(Long.MAX_VALUE);
            await(work);
        }
        var rows = sink.awaitItems(3, Duration.ZERO);
        assertEquals(List.of(1, 2, 3), rows.stream().map(row -> row.get(4)).toList());
        assertEquals("bigint", rows.getFirst().get(0));
        assertNull(rows.getFirst().get(1));
        assertArrayEquals(new byte[] { 1, 2 }, (byte[]) rows.getFirst().get(2));
        assertEquals("true", rows.getFirst().get(3));
        assertEquals(1, sink.terminals());
    }

    @Test
    void streamingFailureAfterOneBatchPreservesTheDriverExceptionAndAllowsRollback() throws Exception {
        await(Mono.from(connection.beginTransaction()).toFuture());
        var sink = new ManualSubscriber<ReactiveResultSet.Row>();
        try (AutoCloseable rollback = () -> await(Mono.from(connection.rollbackTransaction()).toFuture())) {
            var work = db.stream("select 10 / (3 - n) from generate_series(1, $1) n", List.of(5), 2, sink);
            sink.request(Long.MAX_VALUE);
            var failure = assertThrows(ExecutionException.class, () -> await(work)).getCause();
            assertInstanceOf(R2dbcException.class, failure);
            assertEquals(0, failure.getSuppressed().length, "Do not validate an aborted transaction");
            assertSame(failure, sink.failure());
            assertEquals(1, sink.terminals());
            assertEquals(List.of(5, 10), sink.awaitItems(2, Duration.ZERO).stream().map(r -> r.get(0)).toList());
        }
        assertEquals(1, await(db.select("select 1", List.of())).rows().getFirst().get(0));
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void cancellationInsideOnNextAllowsSameTransactionQueryBeforeRollbackAndReuse(boolean bind) throws Exception {
        String sql = "select n from generate_series(1, " + (bind ? "$1" : "10000") + ") n";
        var events = new ArrayList<String>();
        var manager = ReactiveConnectionManager.of(
                () -> Mono.from(connection.beginTransaction()).thenReturn(db).toFuture(),
                used -> Mono.from(connection.rollbackTransaction()).doOnSuccess(v -> events.add("rollback")).toFuture());
        var first = new Flow.Subscriber<ReactiveResultSet.Row>() {
            Flow.Subscription subscription;

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                this.subscription = subscription;
                subscription.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(ReactiveResultSet.Row row) {
                events.add("cancel at " + row.get(0));
                subscription.cancel();
            }

            @Override
            public void onError(Throwable error) {
                events.add("error");
            }

            @Override
            public void onComplete() {
                events.add("complete");
            }
        };
        await(manager.execute(session -> session.stream(sql, bind ? List.of(10_000) : List.of(), 8, first)
                .thenCompose(v -> {
                    assertTrue(session.isTransactionActive());
                    return session.select("select count(*) from pg_cursors where statement = $1", List.of(sql));
                }).thenAccept(rows -> {
                    assertEquals(0L, rows.rows().getFirst().get(0));
                    events.add("portal closed");
                })));
        assertFalse(db.isTransactionActive());
        assertEquals(1, await(manager.execute(session -> session.select("select 1", List.of()))).rows().getFirst().get(0));
        assertEquals(List.of("cancel at 1", "portal closed", "rollback", "rollback"), events);
    }

    @Test
    void sumsAllUpdateCountsIncludingZero() throws Exception {
        assertEquals(0, await(db.update("create temporary table item(id int)", List.of())));
        assertEquals(3, await(db.update("""
                insert into pg_temp.item values (1), (2);
                delete from pg_temp.item where id = 3;
                update pg_temp.item set id = 4 where id = 1
                """, List.of())));
        assertEquals(1, await(db.update("delete from pg_temp.item where id = $1", List.of(4))));
    }
}
