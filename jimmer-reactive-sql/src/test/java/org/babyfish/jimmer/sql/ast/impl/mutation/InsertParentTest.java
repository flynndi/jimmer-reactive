package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeDraft;
import org.babyfish.jimmer.sql.model.TreeNodeProps;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class InsertParentTest {

    private final JSqlClient client = JSqlClient.newBuilder().setEntityManager(new EntityManager(TreeNode.class)).build();

    @Test
    void foreignKeyOnlyDoesNotNeedAnInsert() {
        var child = TreeNodeDraft.$.produce(d -> d.setParentId(9L));
        var command = client.saveCommand(child).setMode(SaveMode.INSERT_ONLY);
        assertNull(InsertOptions.resolve(command).parent((ImmutableSpi) child));
    }

    @Test
    void onlyAppendCanCreateAParent() {
        var child = TreeNodeDraft.$.produce(d -> d.applyParent(p -> p.setName("New")));
        var command = client.saveCommand(child).setMode(SaveMode.INSERT_ONLY);
        assertThrows(UnsupportedOperationException.class, () -> InsertOptions.resolve(command).parent((ImmutableSpi) child));
        var append = command.setAssociatedModeAll(AssociatedSaveMode.APPEND);
        assertEquals(TreeNodeProps.PARENT.unwrap(), InsertOptions.resolve(append).parent((ImmutableSpi) child));
        var override = append.setAssociatedMode(TreeNodeProps.PARENT, AssociatedSaveMode.UPDATE);
        assertThrows(UnsupportedOperationException.class, () -> InsertOptions.resolve(override).parent((ImmutableSpi) child));
    }

    @Test
    void validatesBothNodesBeforeSchedulingTheParent() {
        reject(TreeNodeDraft.$.produce(d -> d.applyParent(p -> p.setId(9).setName("Changed"))));
        reject(TreeNodeDraft.$.produce(d -> d.applyParent(p -> p.setParentId(9L))));
        reject(TreeNodeDraft.$.produce(d -> d.applyParent(p -> p.setChildNodes(List.of()))));
        reject(TreeNodeDraft.$.produce(d -> d.applyParent(p -> p.setName("New")).setChildNodes(List.of())));
    }

    private void reject(TreeNode node) {
        var command = client.saveCommand(node).setMode(SaveMode.INSERT_ONLY)
                .setAssociatedModeAll(AssociatedSaveMode.APPEND);
        assertThrows(UnsupportedOperationException.class, () -> InsertOptions.resolve(command).parent((ImmutableSpi) node));
    }
}
