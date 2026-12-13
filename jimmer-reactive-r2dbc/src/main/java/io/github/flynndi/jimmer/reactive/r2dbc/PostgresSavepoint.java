package io.github.flynndi.jimmer.reactive.r2dbc;

import java.util.UUID;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.r2dbc.spi.Connection;
import reactor.core.publisher.Mono;
import reactor.util.context.ContextView;

record PostgresSavepoint(Connection connection, ContextView context, String name) implements ReactiveConnection.Savepoint {

    static CompletionStage<ReactiveConnection.@Nullable Savepoint> create(Connection connection, ContextView context) {
        var point = new PostgresSavepoint(connection, context, "jimmer_" + UUID.randomUUID().toString().replace("-", ""));
        return Mono.from(connection.createSavepoint(point.name)).<ReactiveConnection.Savepoint> thenReturn(point)
                .contextWrite(context).toFuture();
    }

    @Override
    public CompletionStage<Void> rollback() {
        return Mono.from(connection.rollbackTransactionToSavepoint(name)).contextWrite(context).toFuture();
    }

    @Override
    public CompletionStage<Void> release() {
        return Mono.from(connection.releaseSavepoint(name)).contextWrite(context).toFuture();
    }
}
