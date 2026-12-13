package org.babyfish.jimmer.sql.fetcher;

import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationFetch;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

class AssociationFetchTest {

    private static ReactiveJSqlClientImplementor client() {
        return SqlTestClients.forPlanning();
    }

    private AssociationFetch describe(Fetcher<TreeNode> fetcher) {
        var client = client();
        var node = TreeNodeTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, node).select(node.fetch(fetcher)));
        return AssociationFetch.describe(client, plan.selections());
    }

    @Test
    void identifiesLoadedForeignKeysAndBatchedTargets() {
        var node = TreeNodeFetcher.$;
        assertNull(describe(node.name()));
        assertNull(describe(node.parent()));
        var client = client();
        assertEquals(client.getDefaultBatchSize(), describe(node.parent(node.name())).batchSize());
        assertEquals(client.getDefaultListBatchSize(), describe(node.childNodes(node.name())).batchSize());
        var parent = describe(node.parent(node.name(), cfg -> cfg.batch(3)));
        assertEquals("parent", parent.field().getProp().getName());
        assertEquals(3, parent.batchSize());
        assertEquals(1, parent.depth());
    }

    @Test
    void derivedFieldsOnlyScheduleTheirUnderlyingAssociations() {
        var client = client();
        var book = BookTable.$;
        var author = AuthorTable.$;
        var store = BookStoreTable.$;
        for (var fields : java.util.List.of(BookFetcher.$.name().storeId(), BookFetcher.$.allTableFields())) {
            var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, book).select(book.fetch(fields)));
            assertNull(AssociationFetch.describe(client, plan.selections()));
        }
        var names = QueryPlan
                .prepare(MutableRootQueryImpl.forTable(client, author).select(author.fetch(AuthorFetcher.$.fullName())));
        assertNull(AssociationFetch.describe(client, names.selections()));

        var books = BookStoreFetcher.$.name().books(BookFetcher.$.allTableFields());
        var stores = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, store).select(store.fetch(books)));
        assertEquals("books", AssociationFetch.describe(client, stores.selections()).field().getProp().getName());

        // This formula depends on a many-to-many collection that still needs unsupported SQL.
        var counts = QueryPlan
                .prepare(MutableRootQueryImpl.forTable(client, author).select(author.fetch(AuthorFetcher.$.bookCount())));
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
