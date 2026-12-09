package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PostFetchGuardTest {

    @Test
    void rejectsUnsupportedNestedAssociationBeforeBorrowing() {
        assertRejected(TreeNodeFetcher.$.parent(TreeNodeFetcher.$.childNodes()), "additional SQL");
    }

    @Test
    void neverSilentlyIgnoresFieldPredicates() {
        assertRejected(TreeNodeFetcher.$.parent(TreeNodeFetcher.$, cfg ->
                cfg.filter(args -> args.where(args.getTable().id().eq(10L)))), "ID-only");
        assertRejected(TreeNodeFetcher.$.childNodes(TreeNodeFetcher.$.name(), cfg ->
                cfg.filter(args -> args.where(args.getTable().id().eq(10L)))), "orderBy");
    }

    @Test
    void validatesPredicatesEvenWhenRecursionStopsAtTheRoot() {
        assertRejected(TreeNodeFetcher.$.recursiveChildNodes(cfg -> cfg.depth(0)
                .filter(args -> args.where(args.getTable().id().eq(10L)))), "orderBy");
    }

    @Test
    void validatesJoinedFieldsBeforeBorrowing() {
        var node = TreeNodeFetcher.$;
        var filtered = node.parent(node, cfg -> cfg.filter(args -> args.where(args.getTable().id().eq(10L))));
        assertRejected(node.parent(ReferenceFetchType.JOIN_ALWAYS, filtered), "ID-only");
        assertRejected(node.parent(ReferenceFetchType.JOIN_ALWAYS, node.childNodes()), "additional SQL");
        assertRejected(node.parent(node.name(), cfg -> cfg.fetchType(ReferenceFetchType.JOIN_ALWAYS)
                .filter(args -> args.where(args.getTable().id().eq(10L)))), "JOIN");
    }

    private void assertRejected(Fetcher<TreeNode> fetcher, String message) {
        var client = (JSqlClientImplementor) QueryClients.newBuilder()
                .setEntityManager(new EntityManager(TreeNode.class)).build();
        var calls = new AtomicInteger();
        var execution = new QueryExecution(client, ReactiveConnectionManager.of(
                () -> { calls.incrementAndGet(); throw new AssertionError("Unexpected acquisition"); },
                c -> fail("Unexpected release")
        ), ReactiveExecutor.DEFAULT, null);
        var node = TreeNodeTable.$;
        var query = client.createQuery(node).select(node.fetch(fetcher));
        var failure = execution.execute(query).toCompletableFuture().exceptionNow();
        assertInstanceOf(UnsupportedOperationException.class, failure);
        assertTrue(failure.getMessage().contains(message));
        assertEquals(0, calls.get());
    }
}
