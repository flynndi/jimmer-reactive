package io.github.flynndi.jimmer.reactive.vertx.mariadb;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.babyfish.jimmer.sql.dialect.MariaDbDialect;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.model.mysql.Book;
import org.babyfish.jimmer.sql.model.mysql.BookTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.github.flynndi.jimmer.reactive.vertx.MySqlBookTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.spi.MySQLDriver;

class MariaDbBookTest extends MySqlBookTestSupport {

    @Override
    protected MySQLConnectOptions connectOptions() {
        return MySQLConnectOptions.fromUri(NativeDatabases.MARIADB);
    }

    @Override
    protected ReactiveJSqlClient.Builder clientBuilder(Class<?>... types) {
        return super.clientBuilder(types).setDialect(new MariaDbDialect());
    }

    @Test
    void sharedDriverUsesTheActualProductForKeyRetrievalAndDialectChecks() throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("io.vertx.pgclient.PgException"));
        var explicit = new VertxReactiveConnection(raw, MySQLDriver.INSTANCE);
        assertEquals("MariaDB", db.databaseProductName());
        assertThrows(IllegalArgumentException.class, () -> explicit.validateDialect(new MySqlDialect()));
        assertEquals(41L, await(explicit.insertReturningKey(
                "insert into MYSQL_BOOK(NAME, EDITION) values (?, ?)", List.of("B", 2), "ID")));
        assertEquals(2, await(books(ReactiveExecutor.DEFAULT).findById(Book.class, 41L)).edition());
    }

    @Test
    void enablesVersionedLocksOnlyWithKnownServerSupport() throws Exception {
        var table = BookTable.$;
        var baseline = books(ReactiveExecutor.DEFAULT);
        var meta = raw.databaseMetadata();
        var versioned = clientBuilder(Book.class).setDialect(new MariaDbDialect(meta.majorVersion(), meta.minorVersion()))
                .build();
        await(db.update("insert into MYSQL_BOOK(NAME, EDITION) values ('A', 1)", List.of()));
        for (var wait : List.of(LockWait.NO_WAIT, LockWait.seconds(1), LockWait.SKIP_LOCKED)) {
            var error = assertThrows(ExecutionException.class, () -> await(baseline.createQuery(table)
                    .select(table.id()).forUpdate(LockMode.UPDATE, wait).execute()));
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
            var ids = await(versioned.withConnection(db, bound -> bound.createQuery(table)
                    .select(table.id()).forUpdate(LockMode.UPDATE, wait).execute()));
            assertEquals(List.of(41L), ids);
        }
    }
}
