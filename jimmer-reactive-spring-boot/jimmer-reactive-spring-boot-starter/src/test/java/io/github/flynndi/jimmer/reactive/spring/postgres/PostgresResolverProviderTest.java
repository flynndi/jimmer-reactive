package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.model.provider.ResolverNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeFetcher;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport;

class PostgresResolverProviderTest extends PostgresTestSupport {

    @Test
    void classAndNamedResolversReadUncommittedRowsWithTheSubscriberConnection() {
        var calls = new AtomicInteger();
        var label = new ResolverNode.Label() {
            @Override
            public CompletionStage<Map<Long, String>> resolve(Collection<Long> ids, ReactiveJSqlClient client) {
                calls.incrementAndGet();
                return super.resolve(ids, client);
            }
        };
        ReactiveTransientResolver<Long, List<Long>> related = (ids, bound) -> bound.findById(ResolverNodeFetcher.$, 2L)
                .thenApply(node -> Map.of(1L, List.of(node.id())));
        try (var context = SpringClientTestSupport.context(factory, ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(ResolverNode.class));
            ctx.registerBean(ResolverNode.Label.class, () -> label);
            ctx.registerBean("related", ReactiveTransientResolver.class, () -> related);
        })) {
            await(db.sql("create table resolver_node(id bigint primary key, name text, parent_id bigint)").then());
            var sql = context.getBean(ReactorJSqlClient.class);
            var fields = ResolverNodeFetcher.$.label().related(ResolverNodeFetcher.$.name());
            var read = sql.findOneById(fields, 1L);
            var insert = db.sql("insert into resolver_node values (1,'one',null),(2,'two',1)").then();
            assertEquals(0, calls.get());
            var row = await(tx.transactional(insert.then(read)));
            assertEquals("ONE", row.label());
            assertEquals("two", row.related().getFirst().name());
            assertEquals(1, calls.get());
        }
    }
}
