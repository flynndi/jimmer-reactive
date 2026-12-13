package io.github.flynndi.jimmer.reactive.spring;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class PostgresCacheFactoryTest extends PostgresTestSupport {

    @Test
    void cacheHitsAndTransactionalReadsShareOneClientAndRespectTheSelectedFactory() {
        var cache = new SubscriptionIsolationTest.WarmCache();
        var wrong = ReactiveConnectionManager.of(() -> CompletableFuture.<RecordingConnection>failedFuture(
                new AssertionError("A custom manager escaped Spring")), c -> CompletableFuture.completedFuture(null));
        try (var ctx = SpringClientTestSupport.context(factory, c -> {
            c.registerBean(EntityManager.class, () -> new EntityManager(TreeNode.class));
            c.registerBean(ReactiveCacheFactory.class, () -> cache);
            c.registerBean(ReactiveCustomizer.class, () -> b -> b.setConnectionManager(wrong).setSlaveConnectionManager(wrong));
        })) {
            var client = ctx.getBean(ReactorJSqlClient.class);
            assertSame(cache, client.getCaches().getObjectCache(TreeNode.class));
            assertNull(SpringClientTestSupport.runtime(ctx).getSlaveConnectionManager());
            var read = client.findOneById(TreeNodeFetcher.$.name(), 1L).map(TreeNode::name);
            assertEquals("cached", await(read));
            var probe = db.sql("select name from tree_node").mapValue(String.class).one();
            var names = await(tx.transactional(probe.flatMap(expected -> read.map(result -> {
                assertEquals(expected, result);
                return result;
            }))));
            assertNotEquals("cached", names);
            assertEquals(1, cache.reads);
        }
    }
}
