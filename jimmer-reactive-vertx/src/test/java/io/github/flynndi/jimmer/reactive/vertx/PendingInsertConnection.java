package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Store;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBook;

final class PendingInsertConnection implements ReactiveConnection {

    final List<List<Object>> bindings = new ArrayList<>();
    int acquired;
    int released;
    private CompletableFuture<ReactiveResultSet> pending;

    ReactiveJSqlClient client() {
        return client(new PostgresDialect());
    }

    ReactiveJSqlClient client(Dialect dialect) {
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Store.class, StoreBook.class))
                .setDialect(dialect)
                .setConnectionManager(ReactiveConnectionManager.of(
                        () -> {
                            acquired++;
                            return completedFuture(this);
                        },
                        c -> {
                            assertTrue(pending == null || pending.isDone());
                            released++;
                            return completedFuture(null);
                        }))
                .build();
    }

    @Override
    public CompletableFuture<ReactiveResultSet> select(String sql, List<Object> args) {
        assertTrue(pending == null || pending.isDone());
        assertTrue(sql.startsWith("insert into ") && sql.contains(" returning "), sql);
        bindings.add(args);
        pending = new CompletableFuture<>();
        return pending;
    }

    @Override
    public boolean isTransactionActive() {
        return false;
    }

    void reply(Object... ids) {
        var rows = new ArrayList<ReactiveResultSet.Row>();
        for (Object id : ids) {
            rows.add(index -> {
                assertEquals(0, index);
                return id;
            });
        }
        assertTrue(pending.complete(new ReactiveResultSet(rows)));
    }
}
