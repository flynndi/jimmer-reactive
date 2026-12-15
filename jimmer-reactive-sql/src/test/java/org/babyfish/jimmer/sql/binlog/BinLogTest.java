package org.babyfish.jimmer.sql.binlog;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.v2.JsonCodecV2;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.event.TriggerType;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeProps;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.babyfish.jimmer.sql.model.json.Medicine;
import org.babyfish.jimmer.sql.model.json.MedicineProps;
import org.babyfish.jimmer.sql.model.middle.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

class BinLogTest {

    private static ReactiveJSqlClient.Builder external(Class<?>... types) {
        return ReactiveJSqlClient.newBuilder().setEntityManager(new EntityManager(types))
                .setTriggerType(TriggerType.BINLOG_ONLY);
    }

    @Test
    void mapsColumnNamesAndPreservesOmittedAndExplicitlyNullValues() throws Exception {
        var client = SqlTestClients.forPlanning(external(TreeNode.class));
        var events = new ArrayList<EntityEvent<TreeNode>>();
        client.getTriggers().addEntityListener(TreeNode.class, events::add);
        var log = client.getBinLog();
        var reader = JsonCodec.jsonCodec().treeReader();
        var inserted = reader.read("{\"node_id\":7,\"[Name]\":\"leaf\"}");
        var updated = reader.read("{\"NODE_Id\":7,\"name\":\"moved\",\"parent_id\":null}");
        log.accept("unknown_table", null, inserted);
        log.accept("TREE_NODE", null, reader.read("null"));
        assertTrue(events.isEmpty());
        log.accept("public.tree_node", null, inserted, "replication");
        log.accept("TREE_NODE", inserted, updated);
        log.accept("tree_node", updated, null);

        assertEquals(List.of(EntityEvent.Type.INSERT, EntityEvent.Type.UPDATE, EntityEvent.Type.DELETE),
                events.stream().map(EntityEvent::getType).toList());
        assertEquals("replication", events.getFirst().getReason());
        assertEquals(7L, events.getFirst().getId());
        assertEquals("leaf", events.getFirst().getUnchangedRef(TreeNodeProps.NAME).getValue());
        assertEquals("leaf", events.get(1).getOldEntity().name());
        assertNull(events.get(1).getUnchangedRef(TreeNodeProps.NAME));
        assertFalse(ImmutableObjects.isLoaded(events.get(1).getOldEntity(), TreeNodeProps.PARENT));
        assertTrue(ImmutableObjects.isLoaded(events.get(1).getNewEntity(), TreeNodeProps.PARENT));
        assertNull(events.get(1).getNewEntity().parent());
        assertNull(events.get(1).getUnchangedRef(TreeNodeProps.PARENT).getValue());
        assertEquals("moved", events.getLast().getOldEntity().name());
        assertNull(events.getLast().getNewEntity());
    }

    @Test
    void usesTheConfiguredCodecAndReaderPrecedenceWithoutPublishingPartialRows() throws Exception {
        var codec = new JsonCodecV2(new ObjectMapper().disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT));
        var client = SqlTestClients.forPlanning(external(Medicine.class, TreeNode.class)
                .setDefaultBinLogJsonCodec(codec)
                .setBinLogPropReader(long.class, (p, value) -> value.castTo(Long.class) + 100)
                .setBinLogPropReader(MedicineProps.ID, (p, value) -> Long.parseLong(value.castTo(String.class).substring(2))));
        var ids = new ArrayList<Long>();
        var changes = new ArrayList<Medicine>();
        client.getTriggers().addEntityListener(TreeNode.class, event -> ids.add(event.getNewEntity().id()));
        client.getTriggers().addEntityListener(Medicine.class, event -> changes.add(event.getNewEntity()));
        var reader = codec.treeReader();
        var log = client.getBinLog();
        log.accept("tree_node", null, reader.read("{\"node_id\":5}"));
        assertEquals(List.of(105L), ids);
        var row = reader.read("{\"id\":\"M-5\",\"tags\":[{\"name\":\"green\"}]}");
        log.accept("medicine", null, row);
        assertEquals(5L, changes.getFirst().id());
        assertEquals(List.of(new Medicine.Tag("green", null)), changes.getFirst().tags());
        var invalid = reader.read("{\"id\":\"M-x\"}");
        assertThrows(IllegalArgumentException.class, () -> log.accept("medicine", row, invalid));
        assertEquals(1, changes.size());

        var strict = SqlTestClients.forPlanning(external(TreeNode.class).setDefaultBinLogJsonCodec(codec));
        strict.getTriggers().addEntityListener(TreeNode.class, event -> fail("Unexpected event"));
        var badId = reader.read("{\"node_id\":3.5}");
        assertThrows(IllegalArgumentException.class, () -> strict.getBinLog().accept("tree_node", null, badId));
    }

    @Test
    void reportsOnlyChangedPairsInBothDirectionsAcrossFilteredJoinTables() throws Exception {
        var client = SqlTestClients.forPlanning(external(Shop.class, Customer.class, Vendor.class, Card.class));
        var links = new ArrayList<AssociationEvent>();
        client.getTriggers().addAssociationListener(ShopProps.CUSTOMERS, links::add);
        client.getTriggers().addAssociationListener(CustomerProps.SHOPS, links::add);
        var vip = new ArrayList<AssociationEvent>();
        client.getTriggers().addAssociationListener(ShopProps.VIP_CUSTOMERS, vip::add);
        var reader = JsonCodec.jsonCodec().treeReader();
        var log = client.getBinLog();
        String table = "shop_customer_mapping";
        var row = reader.read("{\"shop_id\":4,\"customer_id\":7,\"deleted_millis\":0,\"type\":\"VIP\"}");
        log.accept(table, null, row, "cdc");
        assertEquals(2, links.size());
        assertTrue(links.stream().allMatch(e -> "cdc".equals(e.getReason())));
        assertTrue(links.stream().anyMatch(e -> e.getSourceId().equals(4L) && e.getAttachedTargetId().equals(7L)));
        assertTrue(links.stream().anyMatch(e -> e.getSourceId().equals(7L) && e.getAttachedTargetId().equals(4L)));
        log.accept(table, row, row);
        log.accept(table, row, reader.read("{\"type\":\"ORDINARY\"}"));
        assertEquals(2, links.size());
        assertEquals(List.of(AssociationEvent.Type.ATTACH, AssociationEvent.Type.DETACH),
                vip.stream().map(AssociationEvent::getType).toList());
        log.accept(table, row, reader.read("{\"deleted_millis\":1}"));
        assertEquals(4, links.size());
        assertEquals(AssociationEvent.Type.DETACH, links.getLast().getType());
        assertThrows(IllegalArgumentException.class, () -> log.accept(table, row, reader.read("{\"shop_id\":null}")));
        assertEquals(4, links.size());
    }

    @Test
    void validatesBothEmbeddedKeysBeforePublishingAndMergesPartialUpdates() throws Exception {
        var client = SqlTestClients.forPlanning(external(Order.class, OrderItem.class, Product.class));
        var changes = new ArrayList<AssociationEvent>();
        client.getTriggers().addAssociationListener(OrderItemProps.PRODUCTS, changes::add);
        var reader = JsonCodec.jsonCodec().treeReader();
        var log = client.getBinLog();
        String table = "order_item_product_mapping";
        var row = reader.read("""
                {"fk_order_item_a":1,"fk_order_item_b":2,"fk_order_item_c":3,
                 "fk_product_alpha":"a","fk_product_beta":"b"}
                """);
        var patch = reader.read("{\"fk_product_beta\":\"c\"}");
        assertThrows(IllegalArgumentException.class, () -> log.accept(table, null, patch));
        assertTrue(changes.isEmpty());
        log.accept(table, row, patch);
        assertEquals(2, changes.size());
        assertEquals("b", ((ProductId) changes.getFirst().getDetachedTargetId()).beta());
        var target = (ProductId) changes.getLast().getAttachedTargetId();
        assertEquals("a", target.alpha());
        assertEquals("c", target.beta());
    }
}
