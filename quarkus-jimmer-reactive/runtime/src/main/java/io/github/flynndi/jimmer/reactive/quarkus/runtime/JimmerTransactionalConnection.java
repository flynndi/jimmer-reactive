package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.reactive.transaction.runtime.pool.TransactionalContextConnection;
import io.vertx.core.Future;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;

/** Quarkus owns the transaction. Delay its final command until the driver has closed each cursor. */
final class JimmerTransactionalConnection extends TransactionalContextConnection
        implements VertxReactiveConnection.CursorTransaction {

    private final SqlConnection connection;
    private Transaction transaction;
    private Map<Flow.Subscription, Future<Void>> cursors;
    private boolean ending;

    JimmerTransactionalConnection(SqlConnection connection) {
        super(connection);
        this.connection = connection;
    }

    @Override
    public Future<Transaction> begin() {
        return connection.begin().map(tx -> {
            transaction = tx;
            return this;
        });
    }

    @Override
    public Transaction transaction() {
        return transaction != null && transaction == connection.transaction() ? this : null;
    }

    @Override
    public Future<Void> completion() {
        return transaction.completion();
    }

    @Override
    public void register(Flow.Subscription cursor, CompletionStage<Void> closed) {
        if (ending)
            throw new IllegalStateException("The transaction is ending");
        if (cursors == null)
            cursors = new HashMap<>();
        var done = Future.fromCompletionStage(closed);
        cursors.put(cursor, done);
        done.onComplete(ignored -> cursors.remove(cursor));
    }

    private Future<Void> drain() {
        ending = true;
        if (cursors == null || cursors.isEmpty())
            return Future.succeededFuture();
        // An operator can terminate inside onNext, before cancel reaches the driver.
        var closed = Future.join(List.copyOf(cursors.values()));
        List.copyOf(cursors.keySet()).forEach(Flow.Subscription::cancel);
        return closed.mapEmpty();
    }

    @Override
    public Future<Void> commit() {
        return drain().compose(ignored -> transaction.commit());
    }

    @Override
    public Future<Void> rollback() {
        return drain().transform(ignored -> transaction.rollback());
    }

    @Override
    public Future<Void> close() {
        // Cancellation can close the connection before the upstream sees cancel.
        return drain().transform(ignored -> connection.close());
    }
}
