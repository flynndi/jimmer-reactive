package io.github.flynndi.jimmer.reactive.r2dbc.mysql;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcTestSupport;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.R2dbcException;
import reactor.core.publisher.Mono;

class MySqlConnectionTest extends R2dbcTestSupport {

    MySqlConnectionTest() {
        super(NativeDatabases.MYSQL, new MySqlDialect());
    }

    @Test
    void returnsOneKeyAndReadsTheEntityWithoutPostgres() throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("io.r2dbc.postgresql.codec.Json"));
        assertEquals(R2dbcDriver.MYSQL, R2dbcDriver.from(factory));
        await(db.update("create temporary table SYS_USER(ID bigint auto_increment primary key, " +
                "DESCRIPTION varchar(30)) auto_increment=41", List.of()));
        var id = await(R2dbcReactiveExecutor.INSTANCE.insertReturningKey(db, "insert into SYS_USER(DESCRIPTION) values (?)",
                List.of(new DbLiteral.DbNull(String.class)), "ID"));
        assertEquals(41L, ((Number) id).longValue());
        var rows = await(db.select("select ID as x, DESCRIPTION as x from SYS_USER", List.of())).rows();
        assertEquals(1, rows.size());
        assertEquals(41L, rows.getFirst().get(0));
        assertNull(rows.getFirst().get(1));

        var client = clientBuilder(SysUser.class).build();
        var user = await(client.findById(SysUserFetcher.$.description(), 41L));
        assertEquals(41L, user.id());
        assertNull(user.description());
    }

    @Test
    void missingIdentityFailsAfterOneWriteWithoutRetry() throws Exception {
        await(db.update("create temporary table item(id bigint)", List.of()));
        var error = assertThrows(ExecutionException.class,
                () -> await(db.insertReturningKey("insert into item(id) values (?)", List.of(42L), "id")));
        assertInstanceOf(org.babyfish.jimmer.sql.exception.ExecutionException.class, error.getCause());
        assertEquals(1, await(db.select("select id from item", List.of())).rows().size());
    }

    @Test
    void propagatesDriverErrorsWithoutPostgresDiagnosticsAndKeepsTheConnectionUsable() throws Exception {
        await(Mono.from(connection.beginTransaction()).toFuture());
        try {
            assertNull(await(db.createSavepoint()));
            var error = assertThrows(ExecutionException.class, () -> await(db.select("select from", List.of())));
            assertInstanceOf(R2dbcException.class, error.getCause());
            assertNull(db.uniqueConstraintViolation(error.getCause()));
            var sql = db.renderSql("select ?", List.of(8), 1);
            var row = await(db.select(sql, List.of(7))).rows().getFirst();
            assertEquals(7, ((Number) row.get(0)).intValue());
        } finally {
            await(Mono.from(connection.rollbackTransaction()).toFuture());
        }
    }
}
