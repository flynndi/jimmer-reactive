package io.github.flynndi.jimmer.reactive.r2dbc.sqlserver;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.r2dbc.PausedQuery;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.ValidationDepth;
import reactor.core.publisher.Mono;

class SqlServerCursorTest extends R2dbcTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String SEED = "create table #jr_rows(ID int identity primary key, n int); " +
            "insert into #jr_rows(n) select top (10000) 0 from sys.all_objects a cross join sys.all_objects b";

    SqlServerCursorTest() {
        super(NativeDatabases.SQL_SERVER, new SqlServerDialect());
    }

    @ParameterizedTest
    @ValueSource(strings = { "select ID from #jr_rows order by ID",
            "select ID from #jr_rows where ID <= @P0 order by ID",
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
                try (var query = new PausedQuery(data, sql, sql.contains("@P0"))) {
                    query.read(2);
                    // The driver can be between two RPCs while downstream demand is paused.
                    awaitCount("select count(*)" + cursors + " and fetch_buffer_size=" + PausedQuery.BATCH +
                            (snapshot ? " and properties like '%Snapshot%'" : ""), 1);
                    query.read(1);
                }
                assertEquals(session, scalar(data, "select @@spid"));
                assertEquals(0, scalar(db, "select count(*)" + cursors));
                if (snapshot)
                    assertEquals(10_000, scalar(data, "select cast(current_value as int) from sys.sequences " +
                            "where name='jr_cursor_r'"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 100, 10_000 })
    void directBatchExecutesBeforeDemandAndReportsAnUnusableConnection(int rows) throws Exception {
        var raw = await(Mono.from(factory.create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture())) {
            var data = new R2dbcReactiveConnection(raw);
            await(data.update(SEED, List.of()));
            var session = scalar(data, "select @@spid");
            await(Mono.from(raw.beginTransaction()).toFuture());
            // The multi-statement control forces direct execution instead of a server cursor.
            var sql = "set nocount on; select top (" + rows + ") ID from #jr_rows order by ID";
            try (var query = new PausedQuery(data, sql, false)) {
                query.read(2);
                assertEquals(0, scalar(db, "select count(*) from sys.dm_exec_cursors(" + session + ") where is_open=1"));
                awaitCount("select row_count from sys.dm_exec_sessions where session_id=" + session, rows);
            } catch (ExecutionException failure) {
                // With a large direct response, r2dbc-mssql 1.0.7 can close the socket while draining.
                // Only a confirmed disconnect may prevent reuse, and cleanup must report it.
                assertEquals(10_000, rows);
                var error = assertInstanceOf(IllegalStateException.class, failure.getCause());
                assertEquals("SQL_SERVER validation failed after cancellation", error.getMessage());
                assertFalse(await(Mono.from(raw.validate(ValidationDepth.LOCAL)).toFuture()));
                return;
            }
            assertEquals(session, scalar(data, "select @@spid"));
            await(Mono.from(raw.rollbackTransaction()).toFuture());
        }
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
