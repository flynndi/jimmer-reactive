package io.github.flynndi.jimmer.reactive.r2dbc;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.model.mysql.Book;
import org.babyfish.jimmer.sql.model.mysql.BookTable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.testing.MySqlBookTests;
import io.github.flynndi.jimmer.reactive.testing.NativeDatabases;
import io.r2dbc.spi.R2dbcException;
import reactor.core.publisher.Mono;

@Tag("mysql")
class MySqlBookTest extends MySqlBookTestSupport {

    MySqlBookTest() {
        super(NativeDatabases.MYSQL, new MySqlDialect());
    }
}

abstract class MySqlBookTestSupport extends R2dbcTestSupport implements MySqlBookTests {

    MySqlBookTestSupport(String uri, MySqlDialect dialect) {
        super(uri, dialect);
    }

    @BeforeEach
    void begin() throws Exception {
        await(db.update(CREATE, List.of()));
        await(Mono.from(connection.beginTransaction()).toFuture());
    }

    @Override
    public ReactiveConnection session() {
        return db;
    }

    @Override
    public ReactiveJSqlClient books(ReactiveExecutor executor) {
        return clientBuilder(Book.class).setExecutor(new R2dbcReactiveExecutor(executor)).build();
    }

    @Override
    public int errorCode(Throwable cause) {
        return assertInstanceOf(R2dbcException.class, cause).getErrorCode();
    }

    @Test
    void cancellationDrainsTheCountBeforeReleasingTheSession() throws Exception {
        await(db.update("insert into MYSQL_BOOK(NAME, EDITION) values ('A', 1)", List.of()));
        var resume = new CompletableFuture<Void>();
        var released = new CompletableFuture<Void>();
        var queries = new AtomicInteger();
        var client = clientBuilder(Book.class)
                .setConnectionManager(ReactiveConnectionManager.of(() -> CompletableFuture.completedFuture(db), used -> {
                    released.complete(null);
                    return CompletableFuture.completedFuture(null);
                }))
                .setExecutor(new R2dbcReactiveExecutor((c, sql, args) -> {
                    queries.incrementAndGet();
                    return c.select(sql, args).thenCompose(rows -> resume.thenApply(ignored -> rows));
                })).build();
        var table = BookTable.$;
        var page = client.createQuery(table).select(table.id()).fetchPage(0, 1).toCompletableFuture();
        assertEquals(1, queries.get());
        assertTrue(page.cancel(false));
        assertFalse(released.isDone());
        resume.complete(null);
        await(released);
        assertEquals(1, queries.get());
        assertEquals("A", await(db.select("select NAME from MYSQL_BOOK", List.of())).rows().getFirst().get(0));
    }

    @AfterEach
    @Override
    public void rollback() throws Exception {
        if (db != null && db.isTransactionActive())
            await(Mono.from(connection.rollbackTransaction()).toFuture());
    }
}
