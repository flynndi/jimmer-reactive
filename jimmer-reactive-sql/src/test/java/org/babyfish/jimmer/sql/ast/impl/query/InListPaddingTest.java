package org.babyfish.jimmer.sql.ast.impl.query;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Collections;
import java.util.List;

import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.model.embedded.Order;
import org.babyfish.jimmer.sql.model.embedded.OrderIdDraft;
import org.babyfish.jimmer.sql.model.embedded.OrderItem;
import org.babyfish.jimmer.sql.model.embedded.OrderTable;
import org.babyfish.jimmer.sql.model.embedded.Product;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

class InListPaddingTest {

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void ordinaryInListRepeatsLastValueWhenEnabled(boolean padding) {
        var client = SqlTestClients.forPlanning(ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(TreeNode.class))
                .setInListPaddingEnabled(padding)
                .setExpandedInListPaddingEnabled(!padding));
        var table = TreeNodeTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, table)
                .where(table.id().in(List.of(1L, 2L, 3L))).select(table.id()));

        String markers = padding ? "?, ?, ?, ?" : "?, ?, ?";
        assertTrue(plan.sql().endsWith("where tb_1_.NODE_ID in (" + markers + ")"), plan.sql());
        assertEquals(padding ? List.of(1L, 2L, 3L, 3L) : List.of(1L, 2L, 3L), plan.variables());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void expandedCompositeInListRepeatsLastPairWhenEnabled(boolean padding) {
        var client = SqlTestClients.forPlanning(ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Order.class, OrderItem.class, Product.class))
                .setDialect(new SqlServerDialect())
                .setInListPaddingEnabled(!padding)
                .setExpandedInListPaddingEnabled(padding));
        var ids = List.of(
                OrderIdDraft.$.produce(d -> d.setX("x1").setY("y1")),
                OrderIdDraft.$.produce(d -> d.setX("x2").setY("y2")),
                OrderIdDraft.$.produce(d -> d.setX("x3").setY("y3")));
        var table = OrderTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, table)
                .where(table.id().in(ids)).select(table.name()));

        String pair = "tb_1_.ORDER_X = ? and tb_1_.ORDER_Y = ?";
        assertTrue(plan.sql().contains(String.join(" or ", Collections.nCopies(padding ? 4 : 3, pair))), plan.sql());
        assertEquals(
                padding ? List.of("x1", "y1", "x2", "y2", "x3", "y3", "x3", "y3") : List.of("x1", "y1", "x2", "y2", "x3", "y3"),
                plan.variables());
    }
}
