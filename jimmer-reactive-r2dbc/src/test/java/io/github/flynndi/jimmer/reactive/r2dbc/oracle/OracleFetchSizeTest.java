package io.github.flynndi.jimmer.reactive.r2dbc.oracle;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.stream.IntStream;

import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.r2dbc.PausedQuery;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.testing.OracleDemand;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ValidationDepth;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class OracleFetchSizeTest extends R2dbcTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    OracleFetchSizeTest() {
        super(NativeDatabases.ORACLE_R2DBC, new OracleDialect());
    }

    @ParameterizedTest(name = "interleaved, bound={0}, first={1}")
    @CsvSource({ "true,1", "false,1", "true,8", "false,8" })
    void queryWhilePausedDoesNotDrainOrInvalidateRoot(boolean bind, int first) throws Exception {
        var raw = await(Mono.from(factory.create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture());
                var probe = new OracleDemand(db)) {
            var session = new R2dbcReactiveConnection(raw);
            await(Mono.from(raw.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(raw.rollbackTransaction()).toFuture())) {
                String sql = probe.sql(bind ? ":P0" : Integer.toString(PausedQuery.ROWS));
                String idSql = "select sys_context('USERENV', 'SID') from dual";
                var id = await(session.select(idSql, List.of())).rows().getFirst().get(0);
                try (var root = new PausedQuery(session, sql, bind)) {
                    root.read(first);
                    assertEquals(PausedQuery.BATCH, probe.count());
                    var result = await(session.select(idSql + " where :P0 = 1", List.of(1)));
                    assertEquals(id, result.rows().getFirst().get(0));
                    assertEquals(PausedQuery.BATCH, probe.count());
                    root.read(PausedQuery.BATCH);
                    assertEquals(2 * PausedQuery.BATCH, probe.count());
                }
                assertTrue(session.isTransactionActive());
                assertEquals(id, await(session.select(idSql, List.of())).rows().getFirst().get(0));
                assertEquals(2 * PausedQuery.BATCH, probe.count());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,8,10000", "false,8,10000", "true,128,10000", "false,128,10000",
            "true,8,100000", "false,8,100000", "true,128,100000", "false,128,100000" })
    void statementFetchSizeOverridesJdbcPrefetchAndCancelDoesNotDrainAllRows(boolean bind, int batch, int rows)
            throws Exception {
        var source = ConnectionFactories.get("r2dbc:" + NativeDatabases.ORACLE_R2DBC + "?defaultRowPrefetch=1024");
        var raw = await(Mono.from(source.create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture());
                var probe = new OracleDemand(db)) {
            var session = new R2dbcReactiveConnection(raw);
            await(Mono.from(raw.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(raw.rollbackTransaction()).toFuture())) {
                var sink = new ManualSubscriber<ReactiveResultSet.Row>();
                var sql = probe.sql(bind ? ":P0" : Integer.toString(rows));
                var work = R2dbcReactiveExecutor.INSTANCE.stream(session, sql, bind ? List.of(rows) : List.of(), batch, sink);
                try {
                    assertEquals(0, probe.count());
                    sink.request(1);
                    assertEquals(1, sink.awaitItems(1, TIMEOUT).size());
                    assertEquals(batch, probe.count());
                    sink.request(batch);
                    assertEquals(IntStream.rangeClosed(1, batch + 1).boxed().toList(),
                            sink.awaitItems(batch + 1, TIMEOUT).stream().map(r -> ((Number) r.get(0)).intValue()).toList());
                    assertEquals(2 * batch, probe.count());
                } finally {
                    sink.cancel();
                    await(work);
                }
                assertTrue(session.isTransactionActive());
                assertEquals(0, sink.terminals());
                assertEquals(batch + 1, sink.itemCount());
                assertEquals(1, await(session.select("select 1 from dual", List.of())).rows().size());
                assertEquals(2 * batch, probe.count());
            }
        }
    }

    @Test
    void defaultRowAccessMaterializesLobs() throws Exception {
        var sql = "select rpad(to_clob('x'), 40000, 'x'), to_blob(hextoraw('abcd')) from dual";
        var result = await(Flux.from(connection.createStatement(sql).fetchSize(1).execute())
                .concatMap(r -> r.map((row, metadata) -> List.of(row.get(0), row.get(1))), 1).single().toFuture());
        assertEquals("x".repeat(40_000), result.get(0));
        assertEquals(ByteBuffer.wrap(new byte[] { (byte) 0xab, (byte) 0xcd }), result.get(1));
    }

    @ParameterizedTest
    @ValueSource(strings = { "rpad(to_clob('x'), 1200000, 'x')", "to_nclob('x')", "to_blob(hextoraw('abcd'))" })
    void rejectLobsBeforeAccessAndKeepConnectionReusable(String lob) throws Exception {
        // With a one-byte prefetch, accessing a temporary BLOB can make JDBC 23.6 fail on close with ORA-17008.
        var source = ConnectionFactories.get("r2dbc:" + NativeDatabases.ORACLE_R2DBC + "?oracle.jdbc.defaultLobPrefetchSize=1");
        var raw = await(Mono.from(source.create()).toFuture());
        try (AutoCloseable close = () -> await(Mono.from(raw.close()).toFuture())) {
            await(Mono.from(raw.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(raw.rollbackTransaction()).toFuture())) {
                var session = new R2dbcReactiveConnection(raw);
                var sink = new ManualSubscriber<ReactiveResultSet.Row>();
                var work = session.stream("select 1, " + lob + " from dual", List.of(), 1, sink);
                sink.request(1);
                var error = assertThrows(ExecutionException.class, () -> await(work));
                var failure = assertInstanceOf(UnsupportedOperationException.class, error.getCause());
                assertTrue(failure.getMessage().contains("LOB"));
                assertEquals(0, sink.itemCount());
                assertEquals(1, sink.terminals());
                assertTrue(await(Mono.from(raw.validate(ValidationDepth.REMOTE)).toFuture()));
            }
        }
    }
}
