package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static java.util.concurrent.CompletableFuture.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.lang.Ref;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.provider.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.testing.TestCache;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;

class PostgresPropertyCacheTest extends PostgresTestSupport {

    private final TestCache parents = new TestCache();
    private final TestCache children = new TestCache();
    private final List<String> statements = new ArrayList<>();

    private ReactiveJSqlClient treeClient() throws Exception {
        await(pool.query("create temporary table tree_node(node_id bigint primary key, name text, parent_id bigint)")
                .execute());
        await(pool.query("insert into pg_temp.tree_node values " +
                "(1,'root',null),(2,'empty',null),(9,'nine',1),(3,'three',1),(10,'orphan',99)").execute());
        return ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(TreeNode.class))
                .setMaxJoinFetchDepth(0)
                .setDialect(new VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setExecutor((c, sql, args) -> {
                    statements.add(sql.toLowerCase(Locale.ROOT));
                    return ReactiveExecutor.DEFAULT.select(c, sql, args);
                })
                .setCacheFactory(new ReactiveCacheFactory() {
                    @Override
                    public ReactiveCache<?, ?> createAssociatedIdCache(ImmutableProp prop) {
                        return parents;
                    }

                    @Override
                    public ReactiveCache<?, ?> createAssociatedIdListCache(ImmutableProp prop) {
                        return children;
                    }
                }).build();
    }

    @Test
    void cachesReferencesByOwnerIncludingNullAndMissingTargets() throws Exception {
        var client = treeClient();
        var node = TreeNodeTable.$;
        var fields = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name());
        var query = client.createQuery(node).orderBy(node.id()).select(node.fetch(fields));
        for (int i = 0; i < 2; i++) {
            var rows = await(query.execute());
            assertNull(rows.getFirst().parent());
            assertNull(rows.getLast().parent());
            assertEquals("root", rows.get(2).parent().name());
            assertEquals("root", rows.get(3).parent().name());
            assertEquals(List.of(1L, 2L, 3L, 9L, 10L), parents.requests.get(i));
        }
        assertEquals(1, parents.writes);
        assertEquals(4, statements.size());
    }

    @Test
    void evictingAMissingReferenceLoadsItsNewTarget() throws Exception {
        var client = treeClient();
        var node = TreeNodeTable.$;
        var fields = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name());
        var query = client.createQuery(node).where(node.id().eq(10L)).select(node.fetch(fields));
        assertNull(await(query.execute()).getFirst().parent());
        assertNull(await(query.execute()).getFirst().parent());
        assertEquals(3, statements.size());
        await(pool.query("insert into pg_temp.tree_node values (99,'found',null)").execute());
        var prop = TreeNodeProps.PARENT.unwrap();
        await(client.getCaches().invalidateKeys(prop.getDeclaringType(), prop, Set.of(10L), null));
        assertEquals("found", await(query.execute()).getFirst().parent().name());
        assertEquals(3, parents.reads);
    }

    @Test
    void groupedParentMissesContinueAtTheJoinDepthLimit() throws Exception {
        var client = treeClient();
        await(pool.query("insert into pg_temp.tree_node values (11,'a',3),(12,'b',9)").execute());
        var node = TreeNodeTable.$;
        var fields = TreeNodeFetcher.$.parent(ReferenceFetchType.JOIN_ALWAYS,
                TreeNodeFetcher.$.parent(ReferenceFetchType.JOIN_ALWAYS, TreeNodeFetcher.$.name()));
        var query = client.createQuery(node).where(node.id().ge(11L)).select(node.fetch(fields));
        for (int i = 0; i < 2; i++) {
            var rows = await(query.execute());
            assertEquals(2, rows.size());
            for (var row : rows)
                assertEquals("root", row.parent().parent().name());
        }
        assertEquals(2, parents.writes);
    }

    @Test
    void cachedListsPreserveOrderAndEmptyResultsAndBypassFieldFilters() throws Exception {
        var client = treeClient();
        var node = TreeNodeTable.$;
        var fields = TreeNodeFetcher.$.childNodes(TreeNodeFetcher.$.name());
        var query = client.createQuery(node).where(node.id().le(2L)).orderBy(node.id()).select(node.fetch(fields));
        var first = await(query.execute());
        assertTrue(first.getLast().childNodes().isEmpty());
        assertTrue(statements.getLast().contains("parent_id"));
        await(pool.query("update pg_temp.tree_node set name = 'new' where node_id = 9").execute());
        var second = await(query.execute());
        assertTrue(second.getLast().childNodes().isEmpty());
        assertEquals(List.of("three", "new"), second.getFirst().childNodes().stream().map(TreeNode::name).toList());
        assertFalse(statements.getLast().contains("parent_id"));
        assertEquals(4, statements.size());
        var reversed = TreeNodeFetcher.$.childNodes(TreeNodeFetcher.$.name(),
                cfg -> cfg.filter(args -> args.orderBy(args.getTable().id().desc())));
        var root = await(client.createQuery(node).where(node.id().eq(1L)).select(node.fetch(reversed)).execute());
        assertEquals(List.of(9L, 3L), root.getFirst().childNodes().stream().map(TreeNode::id).toList());
        assertEquals(2, children.reads);
        assertEquals(1, children.writes);
    }

    @Test
    void resolverParametersPartitionScalarResultsAndNullDisablesCaching() throws Exception {
        await(pool.query("create temporary table resolver_node(id bigint primary key, name text, parent_id bigint)").execute());
        await(pool.query("insert into pg_temp.resolver_node values (1,'one',null)").execute());
        var cache = new TestCache();
        var label = new ResolverNode.Label() {
            volatile String language = "en";

            @Override
            public Ref<SortedMap<String, Object>> getParameterMapRef() {
                return language == null ? null : Ref.of(new TreeMap<>(Map.of("language", language)));
            }
        };
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(ResolverNode.class))
                .setDialect(new VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setCacheFactory(new ReactiveCacheFactory() {
                    @Override
                    public ReactiveCache<?, ?> createResolverCache(ImmutableProp prop) {
                        return prop.equals(ResolverNodeProps.LABEL.unwrap()) ? cache : null;
                    }
                })
                .setTransientResolverProvider(new ReactiveTransientResolverProvider() {
                    @Override
                    public ReactiveTransientResolver<?, ?> get(
                            Class<? extends ReactiveTransientResolver<?, ?>> type, ReactiveJSqlClient client) {
                        return label;
                    }
                }).build();
        var fields = ResolverNodeFetcher.$.label();
        assertEquals("ONE", await(client.findById(fields, 1L)).label());
        await(pool.query("update pg_temp.resolver_node set name = 'un'").execute());
        label.language = "fr";
        assertEquals("UN", await(client.findById(fields, 1L)).label());
        label.language = "en";
        assertEquals("ONE", await(client.findById(fields, 1L)).label());
        assertEquals("UN", await(client.getEntities().forUpdate().findById(fields, 1L)).label());
        label.language = null;
        assertEquals("UN", await(client.findById(fields, 1L)).label());
        assertEquals(3, cache.reads);
        assertEquals(2, cache.writes);
    }

    @Test
    void cachesResolverIdsAndOnlyRecomputesMissingKeysAfterFailureOrInvalidation() throws Exception {
        await(pool.query("create temporary table resolver_node(id bigint primary key, name text, parent_id bigint)").execute());
        await(pool.query("insert into pg_temp.resolver_node values (1,'one',null),(2,'two',1),(3,'three',2)").execute());
        var cache = new TestCache();
        var calls = new ArrayList<List<Long>>();
        ReactiveTransientResolver<Long, List<Long>> related = (ids, bound) -> {
            calls.add(List.copyOf(ids));
            if (calls.size() == 1)
                return failedFuture(new IllegalStateException("resolver failed"));
            return completedFuture(Map.of(1L, List.of(3L, 2L), 2L, List.of(3L)));
        };
        var prop = ResolverNodeProps.RELATED.unwrap();
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(ResolverNode.class))
                .setDialect(new VertxPostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .setCacheFactory(new ReactiveCacheFactory() {
                    @Override
                    public ReactiveCache<?, ?> createResolverCache(ImmutableProp p) {
                        return p.equals(prop) ? cache : null;
                    }
                })
                .setTransientResolverProvider(new ReactiveTransientResolverProvider() {
                    @Override
                    public ReactiveTransientResolver<?, ?> get(String ref, ReactiveJSqlClient client) {
                        return related;
                    }
                }).build();
        var node = ResolverNodeTable.$;
        var fields = ResolverNodeFetcher.$.related(ResolverNodeFetcher.$.name());
        var query = client.createQuery(node).orderBy(node.id()).select(node.fetch(fields));
        var error = assertThrows(ExecutionException.class, () -> await(query.execute()));
        assertEquals("resolver failed", error.getCause().getMessage());
        assertEquals(0, cache.writes);
        var rows = await(query.execute());
        assertEquals(List.of("three", "two"), rows.getFirst().related().stream().map(ResolverNode::name).toList());
        assertTrue(rows.getLast().related().isEmpty());

        await(pool.query("update pg_temp.resolver_node set name = 'new' where id = 3").execute());
        rows = await(query.execute());
        assertEquals("new", rows.getFirst().related().getFirst().name());
        assertEquals(1, cache.writes);
        await(client.getCaches().invalidateKeys(prop.getDeclaringType(), prop, Set.of(2L), null));
        rows = await(query.execute());
        assertEquals("new", rows.get(1).related().getFirst().name());
        var all = List.of(1L, 2L, 3L);
        assertEquals(List.of(all, all, List.of(2L)), calls);
        assertEquals(2, cache.writes);
    }
}
