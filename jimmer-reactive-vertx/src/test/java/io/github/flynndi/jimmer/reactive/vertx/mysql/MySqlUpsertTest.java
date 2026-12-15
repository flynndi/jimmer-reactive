package io.github.flynndi.jimmer.reactive.vertx.mysql;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.MySqlTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

class MySqlUpsertTest extends MySqlTestSupport {

    @Override
    protected Pool createPool(PoolOptions options) {
        return super.createPool(options.setMaxSize(2));
    }

    @Test
    void concurrentSavesResolveToTheSameUniqueRow() throws Exception {
        // A temporary table is invisible to the second session.
        String table = "stock_" + UUID.randomUUID().toString().replace("-", "");
        var client = clientBuilder(StockItem.class).setDatabaseNamingStrategy(new DefaultDatabaseNamingStrategy(false) {
            @Override
            public String tableName(ImmutableType type) {
                return table;
            }
        }).build();
        await(raw.query("create table " + table + "(ID bigint auto_increment primary key, SKU varchar(32) unique, " +
                "DESCRIPTION varchar(32)) engine=InnoDB auto_increment=41").execute());
        try {
            var first = StockItemDraft.$.produce(d -> d.setSku("sku").setDescription("before"));
            var second = StockItemDraft.$.produce(first, d -> d.setDescription("after"));
            var other = await(pool.getConnection());
            try {
                var tx = await(raw.begin());
                var competing = await(other.begin());
                var saved = await(client.withConnection(db, bound -> bound.save(first)));
                assertEquals(41L, saved.getModifiedEntity().id());
                var pending = client.withConnection(new VertxReactiveConnection(other), bound -> bound.save(second));
                assertFalse(pending.toCompletableFuture().isDone());
                await(tx.commit());
                var changed = await(pending);
                assertEquals(41L, changed.getModifiedEntity().id());
                assertEquals(1, changed.getTotalAffectedRowCount());
                await(competing.commit());
            } finally {
                await(other.close());
            }
            var rows = await(raw.query("select DESCRIPTION from " + table).execute());
            assertEquals(1, rows.size());
            assertEquals("after", rows.iterator().next().getString(0));

            // An explicit ID must not update another row that happens to have the same SKU.
            var wrongId = StockItemDraft.$.produce(first, d -> d.setId(88));
            var tx = await(raw.begin());
            try {
                var error = assertThrows(ExecutionException.class,
                        () -> await(client.withConnection(db, bound -> bound.save(wrongId))));
                assertInstanceOf(DatabaseException.class, error.getCause());
            } finally {
                await(tx.rollback());
            }
        } finally {
            await(raw.query("drop table " + table).execute());
        }
    }
}
