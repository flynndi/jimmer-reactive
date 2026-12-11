package io.github.flynndi.jimmer.reactive.quarkus.it;

import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.transaction.Transactional;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

class TransactionTestSupport {
    static Context safeContext(Vertx vertx) {
        var context = VertxContext.getOrCreateDuplicatedContext(vertx);
        VertxContextSafetyToggle.setContextSafe(context, true);
        return context;
    }

    static <T> CompletionStage<T> onContext(Context context, Supplier<Uni<T>> work) {
        var result = new CompletableFuture<T>();
        context.runOnContext(ignored -> Uni.createFrom().deferred(work::get).subscribe()
                .with(result::complete, result::completeExceptionally));
        return result;
    }

    @ApplicationScoped
    public static class Boundary {
        @Transactional
        public <T> Uni<T> run(Supplier<Uni<T>> work) {
            return work.get();
        }
    }
}
