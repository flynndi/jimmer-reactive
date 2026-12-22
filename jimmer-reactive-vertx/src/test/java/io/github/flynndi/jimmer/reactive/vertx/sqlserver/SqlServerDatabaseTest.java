package io.github.flynndi.jimmer.reactive.vertx.sqlserver;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.VertxTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItem;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemTable;
import io.vertx.mssqlclient.MSSQLBuilder;
import io.vertx.mssqlclient.MSSQLConnectOptions;
import io.vertx.mssqlclient.MSSQLConnection;
import io.vertx.mssqlclient.spi.MSSQLDriver;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Tuple;

class SqlServerDatabaseTest extends VertxTestSupport {

    private final List<String> statements = new ArrayList<>();

    @Override
    protected Pool createPool(PoolOptions options) {
        return MSSQLBuilder.pool().connectingTo(MSSQLConnectOptions.fromUri(NativeDatabases.SQL_SERVER))
                .with(options).build();
    }

    @BeforeEach
    void createStock() throws Exception {
        // A simple query creates the local temporary table in the session, outside a prepared procedure.
        await(pool.query("create table #jr_stock(ID bigint identity(41, 1) primary key, " +
                "SKU nvarchar(32) unique, DESCRIPTION nvarchar(32))").execute());
    }

    private ReactiveJSqlClient client(@Nullable MSSQLDriver driver) {
        return ReactiveJSqlClient.newBuilder().setDialect(new SqlServerDialect())
                .setEntityManager(new EntityManager(StockItem.class))
                .setDatabaseNamingStrategy(new DefaultDatabaseNamingStrategy(false) {
                    @Override
                    public String tableName(ImmutableType type) {
                        return "#jr_stock";
                    }
                })
                .setConnectionManager(VertxReactiveConnection.manager(pool, driver))
                .setExecutor((connection, sql, args) -> {
                    assertEquals("Microsoft SQL Server", connection.databaseProductName());
                    statements.add(sql.toLowerCase(Locale.ROOT));
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();
    }

    @Test
    void driverAndMetadataBindTheSameTenParametersInAnOrderedPage() throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("io.vertx.pgclient.PgException"));
        await(pool.query("insert into #jr_stock(SKU) values (N'A'), (N'图书'), (N'C')").execute());
        var item = StockItemTable.$;
        for (var sql : List.of(client(MSSQLDriver.INSTANCE), client(null))) {
            var rows = await(sql.createQuery(item)
                    .where(item.id().in(List.of(41L, 42L, 43L, 44L, 45L, 46L, 47L, 48L)))
                    .orderBy(item.id()).select(item).limit(2, 1).execute());
            assertEquals(List.of(42L, 43L), rows.stream().map(StockItem::id).toList());
            assertEquals("图书", rows.getFirst().sku());
            assertTrue(statements.getLast().contains("in (@p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8)"), statements::toString);
            assertTrue(statements.getLast().endsWith("offset @p9 rows fetch next @p10 rows only"), statements::toString);
        }
        assertEquals(2, statements.size());
        assertEquals(statements.getFirst(), statements.getLast());
    }

    @Test
    void outputRowsAndUpdateCountsAgreeWithStoredValues() throws Exception {
        var client = client(null);
        var input = StockItemDraft.$.produce(d -> d.setSku("A"));
        var saved = await(client.saveCommand(input).setMode(SaveMode.INSERT_ONLY).execute());
        long id = saved.getModifiedEntity().id();
        assertEquals(41L, id);
        assertEquals(1, saved.getAffectedRowCount(StockItem.class));
        assertTrue(statements.getFirst().contains("output inserted."), statements::toString);

        var item = StockItemTable.$;
        assertEquals(1, await(client.createUpdate(item).set(item.description(), "new")
                .where(item.id().eq(id)).execute()));
        assertEquals("new", await(client.findById(StockItem.class, id)).description());
        assertEquals(1, await(client.createDelete(item).where(item.id().eq(id)).execute()));
        assertEquals(0, await(client.createDelete(item).where(item.id().eq(id)).execute()));
        assertEquals(0, await(pool.query("select ID from #jr_stock").execute()).size());
    }

    @ParameterizedTest
    @CsvSource({ "false,true", "true,true", "true,false" })
    void streamingHonorsDemandEvenAfterDirectExecution(boolean direct, boolean cancel) throws Exception {
        var raw = MSSQLConnection.cast(await(pool.getConnection()));
        try (AutoCloseable close = () -> await(raw.close())) {
            var db = await(raw.begin().map(tx -> new VertxReactiveConnection(raw)));
            try (AutoCloseable rollback = () -> await(raw.transaction().rollback())) {
                await(raw.query("insert into #jr_stock(SKU) values ('a'), ('b'), ('c'), ('d'), ('e')").execute());
                var notices = new ArrayList<Integer>();
                raw.infoHandler(info -> notices.add(info.getNumber()));
                String sql = (direct ? "set nocount on; " : "") + "select ID from #jr_stock order by ID";
                var sink = new ManualSubscriber<ReactiveResultSet.Row>();
                var closed = db.stream(sql, List.of(), 2, sink);
                try {
                    sink.request(2);
                    assertEquals(2, sink.awaitItems(2, Duration.ofSeconds(10)).size());
                    sink.request(1);
                    var first = sink.awaitItems(3, Duration.ofSeconds(10));
                    assertEquals(List.of(41L, 42L, 43L), first.stream().map(row -> row.get(0)).toList());
                    if (!cancel) {
                        sink.request(Long.MAX_VALUE);
                        sink.awaitTerminal(Duration.ofSeconds(10));
                        var all = sink.awaitItems(5, Duration.ZERO);
                        assertEquals(List.of(41L, 42L, 43L, 44L, 45L), all.stream().map(row -> row.get(0)).toList());
                    }
                } finally {
                    sink.cancel();
                    await(closed);
                }
                assertEquals(direct, notices.contains(16954), notices::toString);
                assertEquals(cancel ? 0 : 1, sink.terminals());
                assertEquals(cancel ? 3 : 5, sink.itemCount());
                var count = await(raw.query("select count(*) from sys.dm_exec_cursors(@@spid) where is_open=1").execute());
                assertEquals(0, count.iterator().next().getInteger(0));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void snapshotFetchesBatchesAfterEvaluatingTheWholeProjection(boolean bound) throws Exception {
        probe(bound, false);
    }

    @Test
    void multipleStatementsAllowDirectExecutionDespiteTheRequestedFetchSize() throws Exception {
        probe(false, true);
    }

    private void probe(boolean bound, boolean direct) throws Exception {
        var raw = MSSQLConnection.cast(await(pool.getConnection()));
        try (AutoCloseable close = () -> await(raw.close())) {
            var tx = await(raw.begin());
            try (AutoCloseable rollback = () -> await(tx.rollback())) {
                await(raw.query("insert into #jr_stock(SKU) select top (1000) " +
                        "row_number() over (order by (select null)) from sys.all_objects").execute());
                await(raw.query("create sequence jr_cursor_v as int start with 1").execute());
                String sql = (direct ? "set nocount on; " : "") +
                        "select ID, next value for jr_cursor_v over(order by ID) from #jr_stock" +
                        (bound ? " where ID > @p1" : "") + " order by ID";
                var notices = new ArrayList<Integer>();
                raw.infoHandler(info -> notices.add(info.getNumber()));
                var statement = await(raw.prepare(sql));
                var cursor = statement.cursor(bound ? Tuple.of(0) : Tuple.tuple());
                try (AutoCloseable unprepare = () -> await(statement.close());
                        AutoCloseable cancel = () -> await(cursor.close())) {
                    var first = await(cursor.read(2));
                    assertEquals(direct ? 1000 : 2, first.size());
                    assertEquals(direct, notices.contains(16954), notices::toString);
                    assertEquals(!direct, cursor.hasMore());
                    var state = await(raw.query("select properties, fetch_buffer_size from " +
                            "sys.dm_exec_cursors(@@spid) where is_open=1").execute());
                    assertEquals(direct ? 0 : 1, state.size());
                    // A small fetch does not bound the work done to open SQL Server's snapshot cursor.
                    var value = await(raw.query("select cast(current_value as int) from sys.sequences " +
                            "where name='jr_cursor_v'").execute());
                    assertEquals(1000, value.iterator().next().getInteger(0));
                    if (!direct) {
                        assertTrue(state.iterator().next().getString(0).contains("Snapshot"));
                        assertEquals(2, state.iterator().next().getInteger(1));
                        assertEquals(43L, await(cursor.read(1)).iterator().next().getLong(0));
                    }
                }
                var count = await(raw.query("select count(*) from sys.dm_exec_cursors(@@spid) where is_open=1").execute());
                assertEquals(0, count.iterator().next().getInteger(0));
            }
        }
        assertEquals(1, await(pool.query("select 1").execute()).size());
    }
}
