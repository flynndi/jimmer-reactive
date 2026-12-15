package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.model.mysql.Book;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.testing.MySqlBookTests;
import io.vertx.sqlclient.DatabaseException;

public abstract class MySqlBookTestSupport extends MySqlTestSupport implements MySqlBookTests {

    @BeforeEach
    protected void begin() throws Exception {
        await(db.update(CREATE, List.of()));
        await(raw.begin());
    }

    @Override
    public ReactiveConnection session() {
        return db;
    }

    @Override
    public ReactiveJSqlClient books(ReactiveExecutor executor) {
        return clientBuilder(Book.class).setExecutor(executor)
                .setConnectionManager(ReactiveConnectionManager.of(() -> completedFuture(db), c -> completedFuture(null)))
                .build();
    }

    @Override
    public int errorCode(Throwable cause) {
        return assertInstanceOf(DatabaseException.class, cause).getErrorCode();
    }

    @AfterEach
    @Override
    public void rollback() throws Exception {
        if (raw != null && raw.transaction() != null)
            await(raw.transaction().rollback());
    }
}
