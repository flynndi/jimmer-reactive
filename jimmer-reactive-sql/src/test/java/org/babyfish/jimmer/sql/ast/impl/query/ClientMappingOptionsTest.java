package org.babyfish.jimmer.sql.ast.impl.query;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.EnumType;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.model.*;

class ClientMappingOptionsTest {

    @Test
    void rendersTheClientsSchemaAndFetchStrategyAndUsesItsForeignKeyPolicy() {
        var builder = ReactiveJSqlClient.newBuilder().setEntityManager(new EntityManager(TreeNode.class));
        var accounts = SqlTestClients.forPlanning(builder
                .setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy("accounts"))
                .setDefaultReferenceFetchType(ReferenceFetchType.JOIN_ALWAYS)
                .setForeignKeyEnabledByDefault(false));
        var archive = SqlTestClients.forPlanning(builder
                .setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy("archive"))
                .setDefaultReferenceFetchType(ReferenceFetchType.SELECT)
                .setForeignKeyEnabledByDefault(true));
        var node = TreeNodeTable.$;
        var selection = node.fetch(TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name()));
        var joined = QueryPlan.prepare(MutableRootQueryImpl.forTable(accounts, node).select(selection)).sql();
        var separate = QueryPlan.prepare(MutableRootQueryImpl.forTable(archive, node).select(selection)).sql();
        assertTrue(joined.contains("join accounts.TREE_NODE"), joined);
        assertTrue(separate.contains("from archive.TREE_NODE"), separate);
        assertFalse(separate.contains(" join "), separate);

        var parent = ImmutableType.get(TreeNode.class).getProp("parent");
        assertFalse(parent.isTargetForeignKeyReal(accounts.getMetadataStrategy()));
        assertTrue(parent.isTargetForeignKeyReal(archive.getMetadataStrategy()));
    }

    @Test
    void bindsTheConfiguredEnumRepresentation() {
        var builder = ReactiveJSqlClient.newBuilder().setEntityManager(new EntityManager(SaveReturningKeyEntity.class));
        var byName = SqlTestClients.forPlanning(builder);
        var byOrdinal = SqlTestClients.forPlanning(builder.setDefaultEnumStrategy(EnumType.Strategy.ORDINAL));
        var table = SaveReturningKeyEntityTable.$;
        var condition = table.enumKey().eq(SaveReturningKeyEnum.SECOND);
        assertEquals(List.of("SECOND"), QueryPlan.prepare(MutableRootQueryImpl.forTable(byName, table)
                .where(condition).select(table.id())).variables());
        assertEquals(List.of(1), QueryPlan.prepare(MutableRootQueryImpl.forTable(byOrdinal, table)
                .where(condition).select(table.id())).variables());
    }

    @Test
    void rejectsAutoAsTheDefaultFetchTypeAndNegativeOffsetThresholds() {
        var builder = ReactiveJSqlClient.newBuilder();
        assertThrows(IllegalArgumentException.class, () -> builder.setDefaultReferenceFetchType(ReferenceFetchType.AUTO));
        assertThrows(IllegalArgumentException.class, () -> builder.setOffsetOptimizingThreshold(-1));
    }
}
