package io.github.flynndi.jimmer.reactive.vertx;

import java.util.UUID;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;

record PostgresSavepoint(VertxReactiveConnection connection, String name) implements ReactiveConnection.Savepoint {

    static CompletionStage<ReactiveConnection.@Nullable Savepoint> create(VertxReactiveConnection connection) {
        var point = new PostgresSavepoint(connection, "jimmer_" + UUID.randomUUID().toString().replace("-", ""));
        return connection.savepointCommand("savepoint " + point.name).thenApply(ignored -> point);
    }

    @Override
    public CompletionStage<Void> rollback() {
        return connection.savepointCommand("rollback to savepoint " + name);
    }

    @Override
    public CompletionStage<Void> release() {
        return connection.savepointCommand("release savepoint " + name);
    }
}
