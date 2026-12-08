package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class VertxReactiveConnectionTest extends PostgresTestSupport {

    @Test
    void bindsValuesAndLeavesTheConnectionWithItsOwner() throws Exception {
        var raw = await(pool.getConnection());
        try {
            var connection = new VertxReactiveConnection(raw);
            var result = await(ReactiveExecutor.DEFAULT.select(
                    connection,
                    "select $1::bigint, $2::text, $3::integer, pg_backend_pid()",
                    Arrays.asList(7L, "Jimmer '响应式' ?", null)
            ));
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
    void postgresDistinguishesJsonOperatorFromParameters() throws Exception {
        String first = "select '{\"name\":\"?\"}'::jsonb ? ?::text";
        String second = first + ", /* ? */ ?::integer";
        String sql = PostgresParameterMarkers.render(second, List.of(first.length(), second.length()), 2);
        var manager = VertxReactiveConnection.manager(pool);
        var rows = await(manager.execute(c -> c.select(sql, List.of("name", 42)))).rows();
        assertEquals(true, rows.getFirst().get(0));
        assertEquals(42, rows.getFirst().get(1));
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
