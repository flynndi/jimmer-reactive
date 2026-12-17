package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static io.quarkus.reactive.transaction.runtime.TransactionalInterceptorBase.TRANSACTIONAL_METHOD_KEY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support.BookTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.JimmerReactiveResource;
import io.quarkus.reactive.transaction.runtime.ReactiveResource;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.common.vertx.ContextLocals;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;

@QuarkusTest
class ReactiveResourceTest extends BookTestSupport {
    private static final String OWNER = JimmerReactiveResource.class.getPackageName() + ".JimmerTransactionalPool";

    @Inject
    Instance<ReactiveResource> resources;
    @Inject
    TransactionTestSupport.Boundary boundary;
    @Inject
    MutinyJSqlClient sql;
    @Inject
    Vertx vertx;

    @Test
    void resolvesOneResourceAndClearsStateAfterCommitAndRollback() throws Exception {
        assertTrue(resources.isResolvable());
        assertInstanceOf(JimmerReactiveResource.class, resources.get());
        var context = safeContext(vertx);
        await(onContext(context, () -> boundary.run(() -> queryAndVerifyOwner(context))));
        assertClean(context);

        var failure = new IllegalStateException("rollback");
        var failed = onContext(context,
                () -> boundary.run(() -> queryAndVerifyOwner(context).chain(() -> Uni.createFrom().failure(failure))));
        assertSame(failure, assertThrows(ExecutionException.class, () -> await(failed)).getCause());
        assertClean(context);
    }

    @Test
    void cancellationClearsStateOnTheOriginalContext() throws Exception {
        var context = safeContext(vertx);
        var waiting = new CompletableFuture<Void>();
        var cancelled = new CompletableFuture<Void>();
        var pause = Uni.createFrom().nothing()
                .onSubscription().invoke(() -> waiting.complete(null))
                .onCancellation().invoke(() -> cancelled.complete(null));
        var pending = await(onContext(context, () -> {
            var operation = boundary.run(() -> queryAndVerifyOwner(context).chain(() -> pause));
            return Uni.createFrom().item(operation.subscribeAsCompletionStage());
        }));
        await(CompletableFuture.anyOf(waiting, pending));
        await(onContext(context, () -> {
            assertTrue(pending.cancel(false));
            return Uni.createFrom().completionStage(cancelled);
        }));
        assertClean(context);
    }

    private Uni<Void> queryAndVerifyOwner(Context context) {
        assertEquals(Boolean.TRUE, ContextLocals.get(context, TRANSACTIONAL_METHOD_KEY).orElseThrow());
        return sql.findById(TempBook.class, 1L).invoke(book -> {
            assertEquals("original", book.name());
            assertTrue(ContextLocals.get(context, OWNER).isPresent());
        }).replaceWithVoid();
    }

    private static void assertClean(Context context) {
        assertTrue(ContextLocals.get(context, OWNER).isEmpty(), "Jimmer data source owner retained");
        assertTrue(ContextLocals.get(context, TRANSACTIONAL_METHOD_KEY).isEmpty(), "@Transactional marker retained");
    }
}
