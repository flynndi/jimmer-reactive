package org.babyfish.jimmer.sql.fetcher;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.collection.TypedList;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.fetcher.impl.AssociationQueries;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

class AssociationKeyTest {

    @Test
    void tupleKeysBindComponentsInBothDirections() {
        var client = SqlTestClients.forPlanning(new PostgresDialect(),
                new EntityManager(Order.class, OrderItem.class, Product.class));
        var ids = List.<Object> of(
                OrderIdDraft.$.produce(d -> d.setX("x1").setY("y1")),
                OrderIdDraft.$.produce(d -> d.setX("x2").setY("y2")));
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
    void splitInListsWithoutChangingNormalQueryRendering() {
        var dialect = new PostgresDialect() {
            @Override
            public int getMaxInListSize() {
                return 2;
            }
        };
        var client = SqlTestClients.forPlanning(dialect, new EntityManager(TreeNode.class));
        var parent = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name()).getFieldMap().get("parent");
        var plan = AssociationQueries.forField(client, parent).prepare(List.of(1L, 2L, 3L));
        assertTrue(plan.sql().contains(" in (?, ?) or "), plan.sql());
        assertEquals(List.of(1L, 2L, 3L), plan.variables());

        var table = TreeNodeTable.$;
        var normal = QueryPlan
                .prepare(MutableRootQueryImpl.forTable(client, table).where(table.id().in(List.of(1L, 2L))).select(table.id()));
        assertTrue(normal.sql().contains(" = any(?)"), normal.sql());
        assertInstanceOf(TypedList.class, normal.variables().getFirst());
    }
}
