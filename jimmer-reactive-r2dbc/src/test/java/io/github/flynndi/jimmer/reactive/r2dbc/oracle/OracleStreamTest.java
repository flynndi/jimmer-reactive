package io.github.flynndi.jimmer.reactive.r2dbc.oracle;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.babyfish.jimmer.sql.model.DatabaseItemTable;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import reactor.core.publisher.Mono;

class OracleStreamTest extends R2dbcTestSupport {

    private static final int BATCH = 128;
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    OracleStreamTest() {
        super(NativeDatabases.ORACLE_R2DBC, new OracleDialect());
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, BATCH, BATCH + 1, BATCH * 2, 100_000 })
    void orderedOrmStreamKeepsTheCallersTransactionUsable(int rows) throws Exception {
        String table = "JR_ROWS_" + UUID.randomUUID().toString().substring(0, 8);
        var names = new DefaultDatabaseNamingStrategy(false) {
            @Override
            public String tableName(ImmutableType type) {
                return table;
            }
        };
        var client = clientBuilder(DatabaseItem.class).setDatabaseNamingStrategy(names).build();
        var item = DatabaseItemTable.$;
        String ddl = "create table " + table + " as select level id, nullif(level, " + Math.min(3, rows) +
                ") quantity from dual connect by level <= " + Math.max(1, rows);
        await(db.update(ddl, List.of()));
        try (AutoCloseable drop = () -> await(db.update("drop table " + table + " purge", List.of()))) {
            await(Mono.from(connection.beginTransaction()).toFuture());
            try (AutoCloseable rollback = () -> await(Mono.from(connection.rollbackTransaction()).toFuture())) {
                var query = client.createQuery(item).where(item.id().le((long) rows)).orderBy(item.id()).select(item.id());
                var expected = await(query.execute());
                assertEquals(rows, expected.size());
                var publisher = query.stream(BATCH);
                assertOrdered(publisher, expected, 0);
                if (rows > 1) {
                    assertOrdered(publisher, expected, Math.min(3, rows - 1));
                    cancelFirstRow(client);
                }
                if (rows > 0) {
                    var failed = new ManualSubscriber<Long>();
                    client.createQuery(item).orderBy(item.id()).select(item.quantity()).stream(BATCH).subscribe(failed);
                    failed.request(Long.MAX_VALUE);
                    failed.awaitTerminal(TIMEOUT);
                    var error = assertInstanceOf(IllegalStateException.class, failed.failure());
                    assertTrue(error.getMessage().contains("NULL"));
                    assertEquals(Math.min(3, rows) - 1, failed.itemCount());
                }
                assertTrue(db.isTransactionActive());
                assertEquals(expected.stream().limit(1).toList(), await(query.limit(1).execute()));
            }
        }
    }

    private static void assertOrdered(Flow.Publisher<Long> publisher, List<Long> expected, int pause) throws Exception {
        var sink = new ManualSubscriber<Long>();
        publisher.subscribe(sink);
        try {
            if (pause > 0) {
                sink.request(pause);
                assertEquals(expected.subList(0, pause), sink.awaitItems(pause, TIMEOUT));
            }
            sink.request(Long.MAX_VALUE);
            sink.awaitTerminal(TIMEOUT);
            assertNull(sink.failure());
            assertEquals(1, sink.terminals());
            assertEquals(expected, sink.awaitItems(expected.size(), TIMEOUT));
        } finally {
            if (sink.terminals() == 0)
                sink.cancel();
        }
    }

    private void cancelFirstRow(ReactiveJSqlClient client) throws Exception {
        var sink = new ManualSubscriber<Long>();
        var done = new CompletableFuture<Void>();
        var closed = client.withConnection(db, bound -> {
            var item = DatabaseItemTable.$;
            bound.createQuery(item).orderBy(item.id()).select(item.id()).stream(BATCH).subscribe(sink);
            return done;
        });
        try {
            sink.request(1);
            assertEquals(List.of(1L), sink.awaitItems(1, TIMEOUT));
        } finally {
            sink.cancel();
            done.complete(null);
            await(closed);
        }
        assertEquals(0, sink.terminals());
    }
}
