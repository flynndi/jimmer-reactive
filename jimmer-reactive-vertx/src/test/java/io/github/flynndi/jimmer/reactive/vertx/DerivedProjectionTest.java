package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.model.offline.embedded.*;
import io.github.flynndi.jimmer.reactive.vertx.model.offline.generic.*;

class DerivedProjectionTest implements ReactiveConnection {

    private final ArrayDeque<ReactiveResultSet.Row> rows = new ArrayDeque<>();
    private int statements;
    private final ReactiveJSqlClient client = ReactiveJSqlClient.newBuilder()
            .setEntityManager(new EntityManager(GenericTreeNode.class, Transform.class, Machine.class))
            .setConnectionManager(ReactiveConnectionManager.of(() -> completedFuture(this), c -> completedFuture(null)))
            .build();

    @Override
    public CompletionStage<ReactiveResultSet> select(String sql, List<Object> args) {
        statements++;
        return completedFuture(new ReactiveResultSet(List.of(rows.remove())));
    }

    @Override
    public boolean isTransactionActive() {
        return false;
    }

    @Test
    void idViewUsesTheForeignKeyAndHidesTheImplicitReference() {
        rows.add(row(2L, 1L));
        var table = GenericTreeNodeTable.$;
        var node = client.createQuery(table).select(table.fetch(GenericTreeNodeFetcher.$.parentKey()))
                .execute().toCompletableFuture().join().getFirst();
        assertEquals(1L, node.getParentKey());
        assertTrue(((ImmutableSpi) node).__isVisible("parentKey"));
        assertFalse(((ImmutableSpi) node).__isVisible("parent"));
        assertFalse(ImmutableObjects.isLoaded(node, GenericTreeNodeProps.NAME));
        assertEquals(1, statements);
    }

    @Test
    void allTableFieldsUsesTheIdViewWithoutFetchingTheTarget() {
        rows.add(row(2L, "child", 1L));
        var table = GenericTreeNodeTable.$;
        var node = client.createQuery(table).select(table.fetch(GenericTreeNodeFetcher.$.allTableFields()))
                .execute().toCompletableFuture().join().getFirst();
        assertEquals(1L, node.getParentKey());
        assertEquals("child", node.getName());
        assertFalse(((ImmutableSpi) node).__isVisible("parent"));
        assertEquals(1, statements);
    }

    @Test
    void allTableFieldsInChildKeepsTheIdView() {
        rows.add(row(1L));
        rows.add(row(2L, "child", 1L));
        var table = GenericTreeNodeTable.$;
        var fetcher = GenericTreeNodeFetcher.$.children(GenericTreeNodeFetcher.$.allTableFields());
        var parent = client.createQuery(table).select(table.fetch(fetcher))
                .execute().toCompletableFuture().join().getFirst();
        var child = parent.getChildren().getFirst();
        assertEquals(1L, child.getParentKey());
        assertEquals("child", child.getName());
        assertFalse(((ImmutableSpi) child).__isVisible("parent"));
        assertEquals(2, statements);
    }

    @Test
    void computesFormulaFromImplicitPartialEmbeddedFields() {
        rows.add(row(1L, "a", "b"));
        var table = MachineTable.$;
        var value = client.createQuery(table).select(table.fetch(MachineFetcher.$.hosts()))
                .execute().toCompletableFuture().join().getFirst();
        assertEquals(List.of("a", "b"), value.hosts());
        assertFalse(ImmutableObjects.isLoaded(value.location(), "port"));
        assertFalse(((ImmutableSpi) value).__isVisible("location"));
        assertTrue(((ImmutableSpi) value).__isVisible("hosts"));
        assertEquals(1, statements);
    }

    @Test
    void computesFormulaFromImplicitEmbeddedColumns() {
        rows.add(row(1L, 100L, 120L));
        var table = TransformTable.$;
        var value = client.createQuery(table).select(table.fetch(TransformFetcher.$.sourceLeftTop()))
                .execute().toCompletableFuture().join().getFirst();
        assertEquals(100L, value.sourceLeftTop().x());
        assertEquals(120L, value.sourceLeftTop().y());
        assertTrue(((ImmutableSpi) value).__isVisible("sourceLeftTop"));
        assertFalse(((ImmutableSpi) value).__isVisible("source"));
        assertEquals(1, statements);
    }

    @Test
    void partialEmbeddedFetcherLeavesOtherColumnsUnloaded() {
        rows.add(row(1L, 100L));
        var table = TransformTable.$;
        var fetcher = TransformFetcher.$.source(RectFetcher.$.leftTop(PointFetcher.$.x()));
        var value = client.createQuery(table).select(table.fetch(fetcher))
                .execute().toCompletableFuture().join().getFirst();
        assertEquals(100L, value.source().leftTop().x());
        assertFalse(ImmutableObjects.isLoaded(value.source().leftTop(), "y"));
        assertFalse(ImmutableObjects.isLoaded(value.source(), "rightBottom"));
        assertEquals(1, statements);
    }
}
