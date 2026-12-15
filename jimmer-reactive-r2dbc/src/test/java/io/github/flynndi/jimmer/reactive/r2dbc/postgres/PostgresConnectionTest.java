package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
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
