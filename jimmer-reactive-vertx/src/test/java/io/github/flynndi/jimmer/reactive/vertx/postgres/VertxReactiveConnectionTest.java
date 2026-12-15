package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;

class VertxReactiveConnectionTest extends PostgresTestSupport {

    @Test
    void bindsValuesAndLeavesTheConnectionWithItsOwner() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var connection = new VertxReactiveConnection(raw);
            var result = await(ReactiveExecutor.DEFAULT.select(
                    connection,
                    "select $1::bigint, $2::text, $3::integer, pg_backend_pid()",
                    Arrays.asList(7L, "Jimmer '响应式' ?", null)));
            assertEquals(1, result.rows().size());
            var row = result.rows().getFirst();
            assertEquals(7L, row.get(0));
            assertEquals("Jimmer '响应式' ?", row.get(1));
            assertNull(row.get(2));

            var probe = await(raw.query("select pg_backend_pid()").execute());
            assertEquals(probe.iterator().next().getInteger(0), row.get(3));
        } finally {
            await(raw.close());
        }
    }

    @Test
    void updateReportsDatabaseCountsAndReleasesAfterAStatementError() throws Exception {
        var manager = VertxReactiveConnection.manager(pool);
        await(pool.query("create temporary table update_test(id int primary key, note text)").execute());
        await(pool.query("insert into update_test values (1, 'before')").execute());
        var sql = "update update_test set note = $1 where id = $2";
        int matched = await(manager.execute(c -> ReactiveExecutor.DEFAULT.update(c, sql,
                Arrays.asList(new org.babyfish.jimmer.sql.runtime.DbLiteral.DbNull(String.class), 1))));
        int missed = await(manager.execute(c -> ReactiveExecutor.DEFAULT.update(c, sql, List.of("unused", 2))));
        assertEquals(1, matched);
        assertEquals(0, missed);
        var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> await(
                manager.execute(c -> ReactiveExecutor.DEFAULT.update(c, "update update_test set unknown = 1", List.of()))));
        assertEquals("42703", assertInstanceOf(io.vertx.pgclient.PgException.class, failure.getCause()).getSqlState());
        // The pool has a single connection: the probe can run only after release.
        assertNull(await(pool.query("select note from update_test").execute()).iterator().next().getValue(0));
    }

    @Test
    void postgresDistinguishesJsonOperatorFromParameters() throws Exception {
        String first = "select '{\"name\":\"?\"}'::jsonb ? ?::text";
        String second = first + ", /* ? */ ?::integer";
        var manager = VertxReactiveConnection.manager(pool);
        var rows = await(manager.execute(c -> c.select(
                c.renderSql(second, List.of(first.length(), second.length()), 2), List.of("name", 42)))).rows();
        assertEquals(true, rows.getFirst().get(0));
        assertEquals(42, rows.getFirst().get(1));
    }

    @Test
    void mapsBinaryValuesWithoutExposingTheDriverBuffer() throws Exception {
        var bytes = new byte[] { 0, -1, 42 };
        var manager = VertxReactiveConnection.manager(pool);
        var row = await(manager.execute(c -> c.select("select $1::bytea", List.of(bytes)))).rows().getFirst();
        assertArrayEquals(bytes, (byte[]) row.get(0));
    }

    @Test
    void preservesExactNumericValuesAndDistinguishesNanFromSqlNull() throws Exception {
        var manager = VertxReactiveConnection.manager(pool);
        var result = await(manager.execute(c -> c.select(
                "select 9007199254740993.0100::numeric, 'NaN'::numeric, null::numeric", List.of())));
        var row = result.rows().getFirst();
        assertEquals(new BigDecimal("9007199254740993.0100"), row.get(0));
        assertEquals(Double.NaN, row.get(1));
        assertNull(row.get(2));
    }

    @Test
    void preservesRowOrderAndEmptyResults() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var connection = new VertxReactiveConnection(raw);
            String sql = "select n from generate_series(1, $1::int) as n order by n desc";
            var rows = await(connection.select(sql, List.of(3))).rows();
            assertTrue(await(connection.select(sql, List.of(0))).rows().isEmpty());
            assertEquals(List.of(3, 2, 1), rows.stream().map(row -> row.get(0)).toList());
        } finally {
            await(raw.close());
        }
    }
}
