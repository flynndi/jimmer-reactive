package org.babyfish.jimmer.sql.fetcher;

import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.common.AbstractQueryTest;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.model.*;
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
        var client = (JSqlClientImplementor) getSqlClient();
        assertEquals(client.getDefaultBatchSize(), describe(node.parent(node.name())).batchSize());
        assertEquals(client.getDefaultListBatchSize(), describe(node.childNodes(node.name())).batchSize());
        var parent = describe(node.parent(node.name(), cfg -> cfg.batch(3)));
        assertEquals("parent", parent.field().getProp().getName());
        assertEquals(3, parent.batchSize());
        assertEquals(1, parent.depth());
    }

    @Test
    void derivedFieldsOnlyScheduleTheirUnderlyingAssociations() {
        var client = (JSqlClientImplementor) getSqlClient();
        var book = BookTable.$;
        var author = AuthorTable.$;
        var store = BookStoreTable.$;
        for (var fields : java.util.List.of(BookFetcher.$.name().storeId(), BookFetcher.$.allTableFields())) {
            var plan = QueryPlan.prepare(client.createQuery(book).select(book.fetch(fields)));
            assertNull(AssociationFetch.describe(client, plan.selections()));
        }
        var names = QueryPlan.prepare(client.createQuery(author).select(author.fetch(AuthorFetcher.$.fullName())));
        assertNull(AssociationFetch.describe(client, names.selections()));

        var books = BookStoreFetcher.$.name().books(BookFetcher.$.allTableFields());
        var stores = QueryPlan.prepare(client.createQuery(store).select(store.fetch(books)));
        assertEquals("books", AssociationFetch.describe(client, stores.selections()).field().getProp().getName());

        // This formula depends on a many-to-many collection that still needs unsupported SQL.
        var counts = QueryPlan.prepare(client.createQuery(author).select(author.fetch(AuthorFetcher.$.bookCount())));
        assertThrows(UnsupportedOperationException.class, () -> AssociationFetch.describe(client, counts.selections()));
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
