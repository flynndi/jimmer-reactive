package org.babyfish.jimmer.sql.fetcher;

import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.common.AbstractQueryTest;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class AssociationFetchTest extends AbstractQueryTest {

    private AssociationFetch describe(Fetcher<TreeNode> fetcher) {
        var client = (JSqlClientImplementor) getSqlClient();
        var node = TreeNodeTable.$;
        var plan = QueryPlan.prepare(client.createQuery(node).select(node.fetch(fetcher)));
        return AssociationFetch.describe(client, plan.selections());
    }

    @Test
    void identifiesLoadedForeignKeysAndBatchedTargets() {
        var node = TreeNodeFetcher.$;
        assertNull(describe(node.name()));
        assertNull(describe(node.parent()));
        var parent = describe(node.parent(node.name(), cfg -> cfg.batch(3)));
        assertEquals("parent", parent.field().getProp().getName());
        assertEquals(3, parent.batchSize());
        assertEquals(1, parent.depth());
    }

    @Test
    void acceptsOnlySupportedGraphs() {
        var node = TreeNodeFetcher.$;
        assertEquals(2, describe(node.name().recursiveChildNodes(cfg -> cfg.depth(2))).depth());
        assertThrows(UnsupportedOperationException.class, () -> describe(node.recursiveChildNodes()));
        assertThrows(UnsupportedOperationException.class, () -> describe(node.parent(node.childNodes())));
        assertThrows(UnsupportedOperationException.class, () -> describe(node.parent(node.name()).childNodes()));
    }
}
