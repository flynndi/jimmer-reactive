package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleEntitySaveCommand;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeDraft;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class InsertOptionsTest {

    private static SimpleEntitySaveCommand<TreeNode> command(JSqlClient.Builder builder) {
        var client = builder.setEntityManager(new EntityManager(TreeNode.class)).build();
        return client.saveCommand(TreeNodeDraft.$.produce(d -> d.setName("Root"))).setMode(SaveMode.INSERT_ONLY);
    }

    @Test
    void commandOverridesClientInBothDirections() {
        var normal = command(JSqlClient.newBuilder());
        var strict = command(JSqlClient.newBuilder().setMutationTransactionRequired(true));

        assertFalse(InsertOptions.resolve(normal).transactionRequired());
        assertTrue(InsertOptions.resolve(normal.setTransactionRequired(true)).transactionRequired());
        assertTrue(InsertOptions.resolve(strict).transactionRequired());
        assertFalse(InsertOptions.resolve(strict.setTransactionRequired(false)).transactionRequired());
        assertTrue(InsertOptions.resolve(strict).transactionRequired());
    }

    @Test
    void rejectsOtherModesWithoutExecutingTheCommand() {
        var insert = command(JSqlClient.newBuilder());
        for (var mode : SaveMode.values()) {
            if (mode != SaveMode.INSERT_ONLY) {
                assertThrows(UnsupportedOperationException.class, () -> InsertOptions.resolve(insert.setMode(mode)));
            }
        }
    }
}
