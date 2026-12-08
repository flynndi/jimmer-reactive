package org.babyfish.jimmer.sql.fetcher;

import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationQueries;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeProps;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class AssociationQueriesTest {

    private final JSqlClient.Builder builder = JSqlClient.newBuilder()
            .setDialect(new PostgresDialect())
            .setEntityManager(new EntityManager(TreeNode.class));

    @Test
    void selectsFilteredParentsWithScalarBindings() {
        var client = (JSqlClientImplementor) builder.addFilters(new Filter<TreeNodeProps>() {
            @Override
            public void filter(FilterArgs<TreeNodeProps> args) {
                args.where(args.getTable().name().ne("hidden"));
            }
        }).build();
        var field = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name()).getFieldMap().get("parent");
        var queries = AssociationQueries.forField(client, field);
        var plan = queries.prepare(List.of(2L, 9L));
        assertEquals(ExecutionPurpose.LOAD, plan.purpose());
        assertEquals("select tb_1_.NODE_ID, tb_1_.NAME from TREE_NODE tb_1_ " +
                "where tb_1_.NODE_ID in (?, ?) and tb_1_.NAME <> ?", plan.sql());
        assertEquals(List.of(2L, 9L, "hidden"), plan.variables());
        assertEquals(3, plan.variablePositions().size());
        assertThrows(IllegalArgumentException.class, () -> queries.prepare(List.of()));
    }

    @Test
    void selectsGroupingKeyOnlyForMultipleParents() {
        var field = TreeNodeFetcher.$.childNodes(TreeNodeFetcher.$.name()).getFieldMap().get("childNodes");
        var queries = AssociationQueries.forField((JSqlClientImplementor) builder.build(), field);
        var first = queries.prepare(List.of(1L));
        assertEquals("select tb_1_.NODE_ID, tb_1_.NAME from TREE_NODE tb_1_ " +
                "where tb_1_.PARENT_ID = ? order by tb_1_.NODE_ID asc", first.sql());
        assertEquals(1, first.selections().size());
        assertEquals(List.of(1L), first.variables());

        var next = queries.prepare(List.of(2L, 9L));
        assertEquals("select tb_1_.PARENT_ID, tb_1_.NODE_ID, tb_1_.NAME from TREE_NODE tb_1_ " +
                "where tb_1_.PARENT_ID in (?, ?) order by tb_1_.NODE_ID asc", next.sql());
        assertEquals(2, next.selections().size());
        assertEquals(List.of(2L, 9L), next.variables());
        assertEquals(2, next.variablePositions().size());
    }

    @Test
    void rejectsPerParentPaginationBeforePlanningAnyBatch() {
        var field = TreeNodeFetcher.$.childNodes(TreeNodeFetcher.$.name(), cfg -> cfg.limit(1))
                .getFieldMap().get("childNodes");
        var client = (JSqlClientImplementor) builder.build();
        assertThrows(UnsupportedOperationException.class, () -> AssociationQueries.forField(client, field));
    }

    @Test
    void recursiveOrderingOverridesTheDefaultOnEveryBatch() {
        var calls = new AtomicInteger();
        var field = TreeNodeFetcher.$.name().recursiveChildNodes(cfg -> cfg.depth(2).filter(args -> {
            calls.incrementAndGet();
            args.orderBy(args.getTable().id().desc());
        })).getFieldMap().get("childNodes");
        var queries = AssociationQueries.forField((JSqlClientImplementor) builder.build(), field);
        assertEquals(1, calls.get());
        assertEquals("select tb_1_.NODE_ID, tb_1_.NAME from TREE_NODE tb_1_ " +
                "where tb_1_.PARENT_ID = ? order by tb_1_.NODE_ID desc", queries.prepare(List.of(1L)).sql());
        assertEquals("select tb_1_.PARENT_ID, tb_1_.NODE_ID, tb_1_.NAME from TREE_NODE tb_1_ " +
                "where tb_1_.PARENT_ID in (?, ?) order by tb_1_.NODE_ID desc", queries.prepare(List.of(2L, 9L)).sql());
        assertEquals(1, calls.get());
    }

    @Test
    void rejectsNonOrderingFiltersBeforePlanningAnyBatch() {
        var field = TreeNodeFetcher.$.name().recursiveChildNodes(cfg -> cfg.depth(2).filter(args ->
                args.orderBy(args.getTable().id()).where(args.getTable().name().eq("hidden"))
        )).getFieldMap().get("childNodes");
        var client = (JSqlClientImplementor) builder.build();
        assertThrows(UnsupportedOperationException.class, () -> AssociationQueries.forField(client, field));
    }

    @Test
    void fieldOrderWinsOverGlobalOrderWithoutDroppingGlobalPredicates() {
        var client = (JSqlClientImplementor) builder.addFilters(new Filter<TreeNodeProps>() {
            @Override
            public void filter(FilterArgs<TreeNodeProps> args) {
                args.where(args.getTable().name().ne("hidden"));
                args.orderBy(args.getTable().name());
            }
        }).build();
        var field = TreeNodeFetcher.$.name().recursiveChildNodes(cfg -> cfg.depth(2).filter(args ->
                args.orderBy(args.getTable().id())
        )).getFieldMap().get("childNodes");
        var plan = AssociationQueries.forField(client, field).prepare(List.of(2L, 9L));
        assertEquals(List.of(2L, 9L, "hidden"), plan.variables());
        assertTrue(plan.sql().endsWith("order by tb_1_.NODE_ID asc"), plan.sql());
    }
}
