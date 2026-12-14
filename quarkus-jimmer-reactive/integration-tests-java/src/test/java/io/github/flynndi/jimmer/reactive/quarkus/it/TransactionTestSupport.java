package io.github.flynndi.jimmer.reactive.quarkus.it;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.transaction.Transactional;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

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

    static Uni<String> assertStoredCode(MutinyJSqlClient client, long id, String expected) {
        var table = AuditedEntryTable.$;
        return client.createQuery(table).where(table.id().eq(id)).select(table.code()).fetchOne()
                .invoke(code -> assertEquals(expected, code));
    }

    @ApplicationScoped
    public static class Boundary {
        @Transactional
        public <T> Uni<T> run(Supplier<Uni<T>> work) {
            return work.get();
        }
    }
}
