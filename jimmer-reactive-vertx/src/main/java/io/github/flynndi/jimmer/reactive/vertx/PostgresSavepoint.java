package io.github.flynndi.jimmer.reactive.vertx;

import java.util.UUID;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.vertx.sqlclient.SqlConnection;

record PostgresSavepoint(SqlConnection connection, String name) implements ReactiveConnection.Savepoint {

    static CompletionStage<ReactiveConnection.@Nullable Savepoint> create(SqlConnection connection) {
        var point = new PostgresSavepoint(connection, "jimmer_" + UUID.randomUUID().toString().replace("-", ""));
        return connection.query("savepoint " + point.name).execute().<ReactiveConnection.Savepoint> map(point)
                .toCompletionStage();
    }

    @Override
    public CompletionStage<Void> rollback() {
        return connection.query("rollback to savepoint " + name).execute().<Void> mapEmpty().toCompletionStage();
    }

    @Override
    public CompletionStage<Void> release() {
        return connection.query("release savepoint " + name).execute().<Void> mapEmpty().toCompletionStage();
    }
}
