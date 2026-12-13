package io.github.flynndi.jimmer.reactive.spring;

import static java.util.concurrent.CompletableFuture.completedFuture;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

final class RecordingConnection implements ReactiveConnection {
    private final ArrayDeque<CompletionStage<ReactiveResultSet>> replies = new ArrayDeque<>();
    final List<String> statements = new ArrayList<>();
    final List<List<Object>> bindings = new ArrayList<>();
    int borrows;
    int releases;
    boolean transaction;

    ReactiveJSqlClient.Builder builder(Class<?> entityType) {
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(entityType))
                .setDialect(new PostgresDialect())
                .setConnectionManager(ReactiveConnectionManager.of(() -> {
                    borrows++;
                    return completedFuture(this);
                }, connection -> {
                    connection.releases++;
                    return completedFuture(null);
                }));
    }

    CompletableFuture<ReactiveResultSet> pending() {
        var next = new CompletableFuture<ReactiveResultSet>();
        replies.add(next);
        return next;
    }

    void reply(Object... columns) {
        pending().complete(new ReactiveResultSet(List.of(index -> columns[index])));
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        statements.add(sql);
        bindings.add(args);
        return replies.remove();
    }

    @Override
    public boolean isTransactionActive() {
        return transaction;
    }
}
