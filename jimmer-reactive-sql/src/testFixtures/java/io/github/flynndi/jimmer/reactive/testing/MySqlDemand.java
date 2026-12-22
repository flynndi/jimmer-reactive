package io.github.flynndi.jimmer.reactive.testing;

import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;

/** Session counters cover wire traffic, including any drain after downstream cancellation. */
public record MySqlDemand(long executes, long fetches, long resets, long bytes) {

    public static final int ROWS = 10_000;
    public static final int WIDTH = 64;
    private static final String SQL = """
            with d as (
                select 0 i union all select 1 union all select 2 union all select 3 union all select 4
                union all select 5 union all select 6 union all select 7 union all select 8 union all select 9
            )
            select 1 + a.i + 10 * b.i + 100 * c.i + 1000 * e.i + 10000 * f.i as n, repeat('x', %d) as pad
            from d a cross join d b cross join d c cross join d e cross join d f order by n limit ?
            """.formatted(WIDTH);

    public static String sql(boolean bind) {
        return bind ? SQL : SQL.replace("?", Integer.toString(ROWS));
    }

    public static MySqlDemand status(ReactiveConnection connection) throws Exception {
        var sql = "show session status where Variable_name in " +
                "('Com_stmt_execute', 'Com_stmt_fetch', 'Com_stmt_reset', 'Bytes_sent')";
        var counts = new HashMap<String, Long>();
        var result = connection.select(sql, List.of()).toCompletableFuture().get(10, TimeUnit.SECONDS);
        for (var row : result.rows()) {
            counts.put(row.get(0).toString(), Long.parseLong(row.get(1).toString()));
        }
        return new MySqlDemand(counts.get("Com_stmt_execute"), counts.get("Com_stmt_fetch"),
                counts.get("Com_stmt_reset"), counts.get("Bytes_sent"));
    }

    public MySqlDemand since(MySqlDemand before) {
        return new MySqlDemand(executes - before.executes, fetches - before.fetches,
                resets - before.resets, bytes - before.bytes);
    }
}
