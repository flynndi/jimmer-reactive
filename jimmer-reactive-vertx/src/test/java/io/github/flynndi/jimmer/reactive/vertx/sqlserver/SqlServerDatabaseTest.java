package io.github.flynndi.jimmer.reactive.vertx.sqlserver;

import static org.junit.jupiter.api.Assertions.*;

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

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.VertxTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItem;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StockItemTable;
import io.vertx.mssqlclient.MSSQLBuilder;
import io.vertx.mssqlclient.MSSQLConnectOptions;
import io.vertx.mssqlclient.spi.MSSQLDriver;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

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
}
