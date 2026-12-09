package org.babyfish.jimmer.sql.fetcher;

import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.collection.TypedList;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationQueries;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class AssociationKeyTest {

    @Test
    void tupleKeysBindComponentsInBothDirections() {
        var client = (JSqlClientImplementor) JSqlClient.newBuilder()
                .setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Order.class, OrderItem.class, Product.class)).build();
        var ids = List.<Object>of(
                OrderIdDraft.$.produce(d -> d.setX("x1").setY("y1")),
                OrderIdDraft.$.produce(d -> d.setX("x2").setY("y2"))
        );
        var parent = OrderItemFetcher.$.order(OrderFetcher.$.name()).getFieldMap().get("order");
        var children = OrderFetcher.$.orderItems(OrderItemFetcher.$.name()).getFieldMap().get("orderItems");
        for (var field : List.of(parent, children)) {
            var plan = AssociationQueries.forField(client, field).prepare(ids);
            String prefix = field == parent ? "ORDER_" : "FK_ORDER_";
            assertTrue(plan.sql().endsWith("where (tb_1_." + prefix + "X, tb_1_." + prefix + "Y) " +
                    "in ((?, ?), (?, ?))"), plan.sql());
            assertEquals(List.of("x1", "y1", "x2", "y2"), plan.variables());
            assertEquals(4, plan.variablePositions().size());
        }
    }

    @Test
    void associationKeysUsePropertyConverters() {
        var client = (JSqlClientImplementor) JSqlClient.newBuilder()
                .setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(TreeNode.class))
                .setScalarProvider(TreeNodeProps.ID, new ScalarProvider<Long, String>() {
                    @Override
                    public Long toScalar(String value) { return Long.parseLong(value.substring(1)); }

                    @Override
                    public String toSql(Long value) { return "#" + value; }
                }).build();
        var parent = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name()).getFieldMap().get("parent");
        var children = TreeNodeFetcher.$.childNodes(TreeNodeFetcher.$.name()).getFieldMap().get("childNodes");
        for (var field : List.of(parent, children)) {
            var queries = AssociationQueries.forField(client, field);
            assertEquals(List.of("#1"), queries.prepare(List.of(1L)).variables());
            var plan = queries.prepare(List.of(1L, 2L, 3L));
            assertEquals(List.of("#1", "#2", "#3"), plan.variables());
            assertEquals(3, plan.variablePositions().size());
        }
    }

    @Test
    void splitInListsWithoutChangingNormalQueryRendering() {
        var client = (JSqlClientImplementor) JSqlClient.newBuilder()
                .setDialect(new PostgresDialect() {
                    @Override
                    public int getMaxInListSize() { return 2; }
                })
                .setEntityManager(new EntityManager(TreeNode.class)).build();
        var parent = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name()).getFieldMap().get("parent");
        var plan = AssociationQueries.forField(client, parent).prepare(List.of(1L, 2L, 3L));
        assertTrue(plan.sql().contains(" in (?, ?) or "), plan.sql());
        assertEquals(List.of(1L, 2L, 3L), plan.variables());

        var table = TreeNodeTable.$;
        var normal = QueryPlan.prepare(client.createQuery(table).where(table.id().in(List.of(1L, 2L))).select(table.id()));
        assertTrue(normal.sql().contains(" = any(?)"), normal.sql());
        assertInstanceOf(TypedList.class, normal.variables().getFirst());
    }
}
