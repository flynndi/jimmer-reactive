package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.quarkus.reactive.transaction.runtime.ReactiveResource;
import io.smallrye.common.vertx.ContextLocals;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;

import static io.quarkus.reactive.transaction.runtime.TransactionalInterceptorBase.TRANSACTIONAL_METHOD_KEY;

public final class JimmerReactiveResource implements ReactiveResource {

    @Override
    public Uni<Void> beforeCommit(Context context) {
        // Jimmer submits each statement as part of the application's Uni chain.
        return Uni.createFrom().voidItem();
    }

    @Override
    public Uni<Void> afterCommit(Context context) {
        // Quarkus 4.0.1 also invokes this hook after failure and cancellation.
        JimmerTransactionalPool.clearDataSource(context);
        ContextLocals.remove(context, TRANSACTIONAL_METHOD_KEY);
        return Uni.createFrom().voidItem();
    }
}
