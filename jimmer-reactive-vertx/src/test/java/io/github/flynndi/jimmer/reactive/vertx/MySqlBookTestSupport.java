package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.model.mysql.Book;
import org.babyfish.jimmer.sql.model.mysql.BookTable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.MySqlBookTests;
import io.github.flynndi.jimmer.reactive.testing.MySqlDemand;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Folder;
import io.github.flynndi.jimmer.reactive.vertx.model.save.FolderFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.save.FolderTable;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.Tuple;

public abstract class MySqlBookTestSupport extends MySqlTestSupport implements MySqlBookTests {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private VertxReactiveConnection active;

    @BeforeEach
    protected void begin() throws Exception {
        await(db.update(CREATE, List.of()));
        active = await(raw.begin().map(tx -> new VertxReactiveConnection(raw)));
    }

    @Override
    public ReactiveConnection session() {
        return db;
    }

    @Override
    public ReactiveJSqlClient books(ReactiveExecutor executor) {
        return books(executor, db);
    }

    private ReactiveJSqlClient books(ReactiveExecutor executor, ReactiveConnection session) {
        return clientBuilder(Book.class).setExecutor(executor).setConnectionManager(fixed(session)).build();
    }

    private static ReactiveConnectionManager fixed(ReactiveConnection session) {
        return ReactiveConnectionManager.of(() -> completedFuture(session), c -> completedFuture(null));
    }

    @Override
    public int errorCode(Throwable cause) {
        return assertInstanceOf(DatabaseException.class, cause).getErrorCode();
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void partialReadsUseServerFetchAndClosingResetsTheCursor(boolean bind, TestReporter report) throws Exception {
        var before = MySqlDemand.status(db);
        var statement = await(raw.prepare(MySqlDemand.sql(bind)));
        try (AutoCloseable release = () -> await(statement.close())) {
            var cursor = statement.cursor(bind ? Tuple.of(MySqlDemand.ROWS) : Tuple.tuple());
            try (AutoCloseable cancel = () -> await(cursor.close())) {
                var first = await(cursor.read(2));
                assertEquals(2, first.size());
                var rows = first.iterator();
                assertEquals(1, rows.next().getInteger(0));
                assertEquals(2, rows.next().getInteger(0));
                assertTrue(cursor.hasMore());
                var next = await(cursor.read(1));
                assertEquals(1, next.size());
                assertEquals(3, next.iterator().next().getInteger(0));
                assertTrue(cursor.hasMore());
            }
        }
        var delta = MySqlDemand.status(db).since(before);
        report.publishEntry("two reads and early close", delta.toString());
        assertEquals(2, delta.fetches());
        assertEquals(1, delta.resets());
        assertTrue(delta.bytes() < 16_384, delta::toString);
        assertTrue(db.isTransactionActive());
        assertEquals(1, await(raw.query("select 1").execute()).iterator().next().getInteger(0));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void runsLookupsOnTheSameTransactionWithoutDrainingTheCursor(boolean bind, TestReporter report) throws Exception {
        seed(10_000);
        var client = books(ReactiveExecutor.DEFAULT, active);
        var table = BookTable.$;
        var before = MySqlDemand.status(active);
        var sql = "select ID from MYSQL_BOOK" + (bind ? " where ID >= ?" : "") + " order by ID";
        var sink = new ManualSubscriber<ReactiveResultSet.Row>();
        var closed = ReactiveExecutor.DEFAULT.stream(active, sql, bind ? List.of(1L) : List.of(), 8, sink);
        try {
            int offset = 0;
            int fetches = 0;
            for (int count : List.of(2, 1)) {
                sink.request(count);
                int total = offset + count;
                var ids = sink.awaitItems(total, TIMEOUT).subList(offset, total)
                        .stream().map(row -> (Long) row.get(0)).toList();
                assertEquals(List.of(1L, 2L, 3L).subList(offset, total), ids);

                // Reading uncommitted names from the temporary table requires the original session.
                var names = client.createQuery(table).where(table.id().in(ids)).orderBy(table.id()).select(table.name());
                assertEquals(ids.stream().map(Object::toString).toList(), await(names.execute()));
                var paused = MySqlDemand.status(active).since(before);
                fetches++;
                assertEquals(fetches, paused.fetches());
                assertEquals(0, paused.resets());
                offset = total;
            }
        } finally {
            sink.cancel();
            await(closed);
        }
        assertEquals(0, sink.terminals());
        assertEquals(3, sink.itemCount());
        var delta = MySqlDemand.status(active).since(before);
        report.publishEntry("two fetches with intervening lookups", delta.toString());
        assertEquals(2, delta.fetches());
        assertEquals(1, delta.resets());
        assertTrue(delta.bytes() < 16_384, delta::toString);
        assertTrue(active.isTransactionActive());
        assertEquals("4", await(client.findById(Book.class, 4L)).name());
    }

    @Test
    void loadsChildrenForEachStreamedBatchOnTheTransactionSession() throws Exception {
        await(active.update("create temporary table FOLDER(ID bigint primary key, NAME varchar(20), PARENT_ID bigint)",
                List.of()));
        await(active.update("insert into FOLDER values (1,'a',null),(2,'b',null),(3,'c',null),(4,'x',1),(5,'y',3)",
                List.of()));
        var client = clientBuilder(Folder.class).setConnectionManager(fixed(active)).build();
        var folder = FolderTable.$;
        var fields = FolderFetcher.$.children(FolderFetcher.$.name());
        var query = client.createQuery(folder).where(folder.id().le(3L)).orderBy(folder.id()).select(folder.fetch(fields));
        var sink = new ManualSubscriber<Folder>();
        var before = MySqlDemand.status(active);
        query.stream(2).subscribe(sink);
        try {
            sink.request(Long.MAX_VALUE);
            sink.awaitTerminal(TIMEOUT);
            assertNull(sink.failure());
            var rows = sink.awaitItems(3, Duration.ZERO);
            assertEquals(List.of(List.of("x"), List.of(), List.of("y")),
                    rows.stream().map(row -> row.children().stream().map(Folder::name).toList()).toList());
            assertEquals(2, MySqlDemand.status(active).since(before).fetches());
        } finally {
            sink.cancel();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 128, 129, 256, 100_000 })
    void streamedIdsMatchTheSameOrderedQuery(int count, TestReporter report) throws Exception {
        seed(count);
        var table = BookTable.$;
        var query = books(ReactiveExecutor.DEFAULT, active).createQuery(table).orderBy(table.id()).select(table.id());
        var expected = await(query.execute());
        assertEquals(count, expected.size());

        var before = MySqlDemand.status(active);
        var sink = new ManualSubscriber<Long>();
        query.stream(128).subscribe(sink);
        try {
            assertEquals(0, MySqlDemand.status(active).since(before).fetches());
            if (count > 128) {
                sink.request(128);
                assertEquals(expected.subList(0, 128), sink.awaitItems(128, TIMEOUT));
                assertEquals(1, MySqlDemand.status(active).since(before).fetches());
            }
            sink.request(Long.MAX_VALUE);
            sink.awaitTerminal(TIMEOUT);
            assertNull(sink.failure());
            assertEquals(expected, sink.awaitItems(count, Duration.ZERO));
        } finally {
            sink.cancel();
        }
        var delta = MySqlDemand.status(active).since(before);
        report.publishEntry("streamed " + count, delta.toString());
        assertEquals(count / 128 + 1, delta.fetches());
        assertEquals(1, delta.resets());
    }

    @Test
    void cancellingOrFailingDuringMappingReleasesTheCursorBeforeReuse() throws Exception {
        seed(10_000);
        var table = BookTable.$;
        var client = books(ReactiveExecutor.DEFAULT, active);
        for (int i = 0; i < 3; ++i) {
            var before = MySqlDemand.status(active);
            var sink = new ManualSubscriber<Long>();
            var done = new CompletableFuture<Void>();
            var work = client.withConnection(active, bound -> {
                bound.createQuery(table).where(table.id().ge(1L)).orderBy(table.id()).select(table.id())
                        .stream(8).subscribe(sink);
                return done;
            });
            try {
                sink.request(2);
                assertEquals(List.of(1L, 2L), sink.awaitItems(2, TIMEOUT));
                sink.request(1);
                assertEquals(List.of(1L, 2L, 3L), sink.awaitItems(3, TIMEOUT));
            } finally {
                sink.cancel();
                done.complete(null);
                await(work);
            }
            var delta = MySqlDemand.status(active).since(before);
            assertEquals(2, delta.fetches());
            assertEquals(1, delta.resets());
            assertEquals(0, sink.terminals());
        }
        var before = MySqlDemand.status(active);
        var sink = new ManualSubscriber<byte[]>();
        client.createQuery(table).select(table.cover()).stream(8).subscribe(sink);
        sink.request(Long.MAX_VALUE);
        sink.awaitTerminal(TIMEOUT);
        assertInstanceOf(IllegalStateException.class, sink.failure());
        assertTrue(sink.failure().getMessage().contains("NULL element"));
        var delta = MySqlDemand.status(active).since(before);
        assertEquals(1, delta.fetches());
        assertEquals(1, delta.resets());
        assertTrue(active.isTransactionActive());
        rollback();
        await(raw.close());
        raw = null;
        // The session-local table survives rollback and must be visible on the only pool slot.
        assertEquals(0, await(pool.query("select ID from MYSQL_BOOK").execute()).size());
    }

    private void seed(int count) throws Exception {
        var sql = "insert into MYSQL_BOOK(ID, NAME, EDITION) select n, cast(n as char), n from (" +
                MySqlDemand.sql(true) + ") ids";
        assertEquals(count, await(db.update(sql, List.of(count))));
    }

    @AfterEach
    @Override
    public void rollback() throws Exception {
        if (raw != null && raw.transaction() != null)
            await(raw.transaction().rollback());
    }
}
