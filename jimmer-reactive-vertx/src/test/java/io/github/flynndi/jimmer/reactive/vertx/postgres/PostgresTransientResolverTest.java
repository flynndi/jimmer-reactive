package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.model.provider.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;

class PostgresTransientResolverTest extends PostgresTestSupport {

    @Test
    void resolvesClassAndNamedFieldsInTheCallerTransactionAndPreservesTargetOrder() throws Exception {
        var node = ResolverNodeTable.$;
        var input = new ArrayList<List<Long>>();
        var seen = new ArrayList<ReactiveConnection>();
        var lookupCount = new AtomicInteger();
        var leaked = new AtomicReference<ReactiveJSqlClient>();
        ReactiveTransientResolver<Long, List<Long>> related = (ids, bound) -> {
            input.add(List.copyOf(ids));
            leaked.set(bound);
            return completedFuture(Map.of(1L, List.of(3L, 2L), 2L, List.of(3L)));
        };
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(ResolverNode.class))
                .setDialect(new VertxPostgresDialect())
                .setDefaultBatchSize(2)
                .setTransientResolverProvider(new ReactiveTransientResolverProvider() {
                    @Override
                    public ReactiveTransientResolver<?, ?> get(String ref, ReactiveJSqlClient client) {
                        assertEquals("related", ref);
                        lookupCount.incrementAndGet();
                        return related;
                    }
                })
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((c, sql, args) -> {
                    seen.add(c);
                    return ReactiveExecutor.DEFAULT.select(c, sql, args);
                }).build();
        var raw = await(pool.getConnection());
        try {
            await(raw.query("create temporary table resolver_node(id bigint primary key, name text, parent_id bigint)")
                    .execute());
            var tx = await(raw.begin());
            await(raw.query("insert into pg_temp.resolver_node values (1,'one',null),(2,'two',1),(3,'three',2)").execute());
            var connection = new VertxReactiveConnection(raw);
            var fields = ResolverNodeFetcher.$.label().related(ResolverNodeFetcher.$.name())
                    .parent(ResolverNodeFetcher.$.label());
            var rows = await(client.withConnection(connection,
                    scoped -> scoped.createQuery(node).orderBy(node.id()).select(node.id(), node.fetch(fields)).execute()));
            var first = rows.getFirst().get_2();
            assertEquals("ONE", first.label());
            assertNull(first.parent());
            assertEquals(List.of("three", "two"), first.related().stream().map(ResolverNode::name).toList());
            assertEquals("ONE", rows.get(1).get_2().parent().label());
            assertTrue(rows.get(2).get_2().related().isEmpty());
            assertEquals(List.of(List.of(1L, 2L), List.of(3L)), input);
            assertEquals(1, lookupCount.get());
            var joined = ResolverNodeFetcher.$.parent(ReferenceFetchType.JOIN_ALWAYS, ResolverNodeFetcher.$.label());
            var joinedRows = await(client.withConnection(connection,
                    scoped -> scoped.createQuery(node).orderBy(node.id()).select(node.fetch(joined)).execute()));
            assertNull(joinedRows.getFirst().parent());
            assertEquals("TWO", joinedRows.getLast().parent().label());
            seen.forEach(c -> assertSame(connection, c));
            assertInstanceOf(IllegalStateException.class, leaked.get().findById(ResolverNode.class, 1L)
                    .toCompletableFuture().exceptionNow());
            await(tx.rollback());
            assertEquals(0L,
                    await(raw.query("select count(*) from pg_temp.resolver_node").execute()).iterator().next().getLong(0));
        } finally {
            await(raw.close());
        }
    }
}
