package io.github.flynndi.jimmer.reactive.spring.client;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.sql.model.provider.ResolverNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeFetcher;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.support.ProbeConnectionFactory;
import io.github.flynndi.jimmer.reactive.spring.support.RecordingConnection;
import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;
import reactor.test.StepVerifier;

class ResolverScopeTest {

    private static final ResolverNodeFetcher RELATED = ResolverNodeFetcher.$.related();

    @Test
    void overlappingResolverKeysStillFailThroughTheSpringProvider() {
        var connection = new RecordingConnection();
        connection.reply(1L);
        connection.reply(1L);
        try (var context = context((ids, scoped) -> scoped.findByIds(RELATED, ids).thenApply(rows -> Map.of()))) {
            var sql = context.getBean(ReactorJSqlClient.class);
            StepVerifier.create(sql.withConnection(connection, scoped -> scoped.findById(RELATED, 1L)))
                    .expectErrorMatches(
                            ex -> ex instanceof IllegalStateException && ex.getMessage().contains("overlapping IDs"))
                    .verify();
        }
    }

    @Test
    void cancellationStopsTheNextResolverQueryAndExpiresTheBoundClient() {
        var connection = new RecordingConnection();
        connection.reply(1L);
        var gate = new CompletableFuture<Void>();
        var leaked = new AtomicReference<ReactiveJSqlClient>();
        try (var context = context((ids, scoped) -> {
            leaked.set(scoped);
            return gate.thenCompose(ignored -> scoped.findById(ResolverNodeFetcher.$, 1L))
                    .thenApply(row -> Map.of());
        })) {
            var sql = context.getBean(ReactorJSqlClient.class);
            var pending = sql.withConnection(connection, scoped -> scoped.findById(RELATED, 1L)).toFuture();
            assertNotNull(leaked.get());
            assertTrue(pending.cancel(false));
            gate.complete(null);
            assertEquals(1, connection.statements.size());
            var expired = leaked.get().findById(RELATED, 1L).toCompletableFuture();
            assertInstanceOf(IllegalStateException.class, expired.exceptionNow());
        }
    }

    private static AnnotationConfigApplicationContext context(ReactiveTransientResolver<Long, List<Long>> related) {
        return SpringClientTestSupport.context(new ProbeConnectionFactory(), ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(ResolverNode.class));
            ctx.registerBean("related", ReactiveTransientResolver.class, () -> related);
        });
    }
}
