package io.github.flynndi.jimmer.reactive.r2dbc.mariadb;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.time.LocalDateTime;
import java.util.List;

import org.babyfish.jimmer.sql.dialect.MariaDbDialect;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.model.mysql.Book;
import org.babyfish.jimmer.sql.model.mysql.BookDraft;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.r2dbc.MySqlBookTestSupport;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;

class MariaDbBookTest extends MySqlBookTestSupport {

    MariaDbBookTest() {
        super(NativeDatabases.MARIADB, new MariaDbDialect());
    }

    @Test
    void nativeConnectorPreservesPositionalBindingsAndMicroseconds() throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("io.asyncer.r2dbc.mysql.MySqlConnectionFactory"));
        assertEquals(R2dbcDriver.MARIADB, R2dbcDriver.from(factory));
        assertEquals("MariaDB", db.databaseProductName());
        assertThrows(IllegalArgumentException.class, () -> db.validateDialect(new MySqlDialect()));
        var time = LocalDateTime.of(2026, 12, 14, 10, 11, 12, 123456000);
        String sql = "select ?, cast(? as datetime(6))";
        assertEquals(sql, db.renderSql(sql, List.of(8, 16), 2));
        var row = await(db.select(sql, List.of("一?", time))).rows().getFirst();
        assertEquals("一?", row.get(0));
        assertEquals(time, row.get(1));
    }

    @Test
    void driverGeneratedKeyAndExplicitReturningUseSeparatePaths() throws Exception {
        var key = await(db.insertReturningKey("insert into MYSQL_BOOK(NAME, EDITION) values (?, ?)", List.of("A", 1), "ID"));
        assertEquals(41L, key);
        // SQL with its own RETURNING clause goes through select, without a second returnGeneratedValues request.
        var rows = await(db.select("insert into MYSQL_BOOK(NAME, EDITION) values (?, ?) returning ID, NAME",
                List.of("B", 1))).rows();
        assertEquals(1, rows.size());
        assertEquals(42L, rows.getFirst().get(0));
        assertEquals("B", rows.getFirst().get(1));
        var client = clientBuilder(Book.class).build();
        var edit = BookDraft.$.produce(d -> d.setId(41).setEdition(2));
        var saved = await(client.saveCommand(edit).setMode(UPDATE_ONLY).execute());
        assertEquals(1, saved.getAffectedRowCount(Book.class));
        assertEquals(2, await(client.findById(Book.class, 41L)).edition());
        rollback();
        assertTrue(await(db.select("select ID from MYSQL_BOOK", List.of())).rows().isEmpty());
    }
}
