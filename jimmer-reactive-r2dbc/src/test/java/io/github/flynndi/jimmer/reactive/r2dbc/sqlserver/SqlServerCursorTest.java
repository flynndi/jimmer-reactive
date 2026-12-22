package io.github.flynndi.jimmer.reactive.r2dbc.sqlserver;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.Statement;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class SqlServerCursorTest extends R2dbcTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String SEED = "create table #jr_rows(ID int identity primary key, n int); " +
            "insert into #jr_rows(n) select top (10000) 0 from sys.all_objects a cross join sys.all_objects b";

    SqlServerCursorTest() {
        super(NativeDatabases.SQL_SERVER, new SqlServerDialect());
    }

    @Test
    void rejectsStreamingEvenInsideAnActiveTransaction() throws Exception {
        await(Mono.from(connection.beginTransaction()).toFuture());
        try (AutoCloseable rollback = () -> await(Mono.from(connection.rollbackTransaction()).toFuture())) {
            var failure = assertThrows(ExecutionException.class,
                    () -> await(db.stream("select 1", List.of(), 8, new ManualSubscriber<>())));
            assertInstanceOf(UnsupportedOperationException.class, failure.getCause());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "select ID from #jr_rows order by ID",
            "select ID from #jr_rows where ID > @P0 order by ID",
            "select ID, next value for jr_cursor_r from #jr_rows" })
    void cursorFetchesEightRowsAndClosesOnCancellation(String sql) throws Exception {
        var raw = await(Mono.from(factory.create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture())) {
            var data = new R2dbcReactiveConnection(raw);
            await(Mono.from(raw.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(raw.rollbackTransaction()).toFuture())) {
                await(data.update(SEED, List.of()));
                boolean snapshot = sql.contains("next value");
                if (snapshot)
                    await(data.update("create sequence jr_cursor_r as int start with 1", List.of()));
                var session = scalar(data, "select @@spid");
                var cursors = " from sys.dm_exec_cursors(" + session + ") where is_open=1";
                var statement = raw.createStatement(sql).fetchSize(8);
                if (sql.contains("@P0"))
                    statement.bind("P0", 0);
                var sink = subscribe(statement);
                try {
                    sink.request(2);
                    assertEquals(List.of(1, 2), sink.awaitItems(2, TIMEOUT));
                    // The driver can be between two RPCs while downstream demand is paused.
                    awaitCount("select count(*)" + cursors + " and fetch_buffer_size=8" +
                            (snapshot ? " and properties like '%Snapshot%'" : ""), 1);
                    sink.request(1);
                    assertEquals(List.of(1, 2, 3), sink.awaitItems(3, TIMEOUT));
                } finally {
                    sink.cancel();
                }
                assertEquals(session, scalar(data, "select @@spid"));
                assertEquals(0, scalar(db, "select count(*)" + cursors));
                assertEquals(0, sink.terminals());
                if (snapshot)
                    assertEquals(10_000, scalar(data, "select cast(current_value as int) from sys.sequences " +
                            "where name='jr_cursor_r'"));
            }
        }
    }

    @Test
    void directBatchExecutesAllRowsBeforeTheConsumerAsksForMore() throws Exception {
        var raw = await(Mono.from(factory.create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture())) {
            var data = new R2dbcReactiveConnection(raw);
            await(data.update(SEED, List.of()));
            var session = scalar(data, "select @@spid");
            var statement = raw.createStatement("set nocount on; select ID from #jr_rows order by ID").fetchSize(8);
            var sink = subscribe(statement);
            try {
                sink.request(2);
                assertEquals(List.of(1, 2), sink.awaitItems(2, TIMEOUT));
                assertEquals(0, scalar(db, "select count(*) from sys.dm_exec_cursors(" + session + ") where is_open=1"));
                awaitCount("select row_count from sys.dm_exec_sessions where session_id=" + session, 10_000);
            } finally {
                sink.cancel();
            }
        }
    }

    private static ManualSubscriber<Integer> subscribe(Statement statement) {
        var sink = new ManualSubscriber<Integer>();
        var rows = Flux.from(statement.execute())
                .concatMap(result -> result.map((row, meta) -> row.get(0, Integer.class)), 1);
        JdkFlowAdapter.publisherToFlowPublisher(rows).subscribe(sink);
        return sink;
    }

    private void awaitCount(String sql, int expected) throws Exception {
        var deadline = System.nanoTime() + TIMEOUT.toNanos();
        int count;
        while ((count = scalar(db, sql)) != expected && System.nanoTime() < deadline)
            Thread.sleep(10);
        assertEquals(expected, count, sql);
    }

    private static int scalar(R2dbcReactiveConnection connection, String sql) throws Exception {
        return ((Number) await(connection.select(sql, List.of())).rows().getFirst().get(0)).intValue();
    }
}
