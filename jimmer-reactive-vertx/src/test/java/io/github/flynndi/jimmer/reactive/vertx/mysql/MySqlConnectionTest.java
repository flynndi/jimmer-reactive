package io.github.flynndi.jimmer.reactive.vertx.mysql;

import static org.junit.jupiter.api.Assertions.*;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.vertx.MySqlTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.core.buffer.Buffer;
import io.vertx.mysqlclient.spi.MySQLDriver;
import io.vertx.sqlclient.DatabaseException;

class MySqlConnectionTest extends MySqlTestSupport {

    @Test
    void readsTheGeneratedIdAndFindsTheEntityWithoutPostgres() throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("io.vertx.pgclient.PgException"));
        await(raw.query("create temporary table SYS_USER(ID bigint auto_increment primary key, " +
                "DESCRIPTION varchar(30)) auto_increment=41").execute());
        var id = await(ReactiveExecutor.DEFAULT.insertReturningKey(db,
                "insert into SYS_USER(DESCRIPTION) values (?)", List.of(new DbLiteral.DbNull(String.class)), "ID"));
        assertEquals(41L, id);
        var client = clientBuilder(SysUser.class).build();
        var user = await(client.withConnection(db, bound -> bound.findById(SysUserFetcher.$.description(), 41L)));
        assertEquals(41L, user.id());
        assertNull(user.description());
    }

    @Test
    void missingIdentityFailsAfterOneWriteWithoutRetry() throws Exception {
        var db = new VertxReactiveConnection(raw, MySQLDriver.INSTANCE);
        await(raw.query("create temporary table item(id bigint)").execute());
        String sql = "insert into item(id) values (?)";
        assertInstanceOf(IllegalArgumentException.class,
                db.insertReturningKey(sql, List.of(42L), " ").toCompletableFuture().exceptionNow());
        var error = assertThrows(ExecutionException.class, () -> await(db.insertReturningKey(sql, List.of(42L), "id")));
        assertInstanceOf(org.babyfish.jimmer.sql.exception.ExecutionException.class, error.getCause());
        assertEquals(1, await(raw.query("select id from item").execute()).size());
    }

    @Test
    void roundTripsBinaryAndLocalTimeWithTheNativeDriver() throws Exception {
        var db = new VertxReactiveConnection(raw, MySQLDriver.INSTANCE);
        var now = LocalDateTime.of(2026, 12, 14, 1, 2, 3, 456000000);
        var bytes = new byte[] { 0, 42, -1 };
        await(raw.query("create temporary table item(a varbinary(4), b varbinary(4), t datetime(6))").execute());
        int count = await(db.update("insert into item values (?, ?, ?)", List.of(bytes, Buffer.buffer(bytes), now)));
        assertEquals(1, count);
        var row = await(db.select("select a as x, b as x, t from item", List.of()))
                .rows().getFirst();
        assertArrayEquals(bytes, (byte[]) row.get(0));
        assertArrayEquals(bytes, (byte[]) row.get(1));
        assertEquals(now, row.get(2));
    }

    @Test
    void releasesTheOnlyPoolSlotAfterUsingAnExplicitTransaction() throws Exception {
        await(raw.query("create temporary table SYS_USER(ID bigint primary key, DESCRIPTION varchar(30))").execute());
        var client = clientBuilder(SysUser.class).build();
        var tx = await(raw.begin());
        try {
            await(raw.query("insert into SYS_USER values(7, 'pending')").execute());
            var row = await(client.withConnection(db, bound -> bound.findById(SysUserFetcher.$.description(), 7L)));
            assertEquals("pending", row.description());
            assertTrue(db.isTransactionActive());
        } finally {
            await(tx.rollback());
        }
        await(raw.close());
        raw = null;
        // Two independent borrows from the single-slot pool must both complete.
        assertNull(await(client.findById(SysUserFetcher.$.description(), 7L)));
        assertNull(await(client.findById(SysUserFetcher.$.description(), 7L)));
    }

    @Test
    void leavesIntegrityErrorsAndRollbackToTheCaller() throws Exception {
        await(db.update("create temporary table item(id int primary key)", List.of()));
        var tx = await(raw.begin());
        assertTrue(db.isTransactionActive());
        assertNull(await(db.createSavepoint()));
        String insert = "insert into item values (?)";
        assertEquals(1, await(db.update(insert, List.of(1))));
        var error = assertThrows(ExecutionException.class, () -> await(db.update(insert, List.of(1))));
        var failure = assertInstanceOf(DatabaseException.class, error.getCause());
        assertEquals("23000", failure.getSqlState());
        assertNull(db.uniqueConstraintViolation(failure));
        assertTrue(db.isTransactionActive());
        await(tx.rollback());
        assertFalse(db.isTransactionActive());
        assertTrue(await(db.select("select id from item", List.of())).rows().isEmpty());
    }
}
