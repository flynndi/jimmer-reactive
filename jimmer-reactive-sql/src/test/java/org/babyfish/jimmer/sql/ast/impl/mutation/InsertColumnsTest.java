package org.babyfish.jimmer.sql.ast.impl.mutation;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeDraft;
import org.babyfish.jimmer.sql.model.embedded.Machine;
import org.babyfish.jimmer.sql.model.embedded.MachineDraft;
import org.babyfish.jimmer.sql.model.wild.Task;
import org.babyfish.jimmer.sql.model.wild.TaskDraft;
import org.babyfish.jimmer.sql.model.wild.Worker;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

class InsertColumnsTest {

    private final ReactiveJSqlClientImplementor client = SqlTestClients.forPlanning(new PostgresDialect(),
            new EntityManager(Task.class, Worker.class, TreeNode.class));

    @Test
    void omitsGeneratedKeyAndUnloadedFieldsButKeepsExplicitNull() {
        var task = TaskDraft.$.produce(d -> d.setTaskName("task"));
        assertEquals(List.of("NAME"), columns(task));
        assertEquals(List.of("NAME", "OWNER_ID"), columns(TaskDraft.$.produce(task, d -> d.setOwner(null))));
    }

    @Test
    void requiresAnUnassignedIdentity() {
        var explicit = TaskDraft.$.produce(d -> d.setId(7).setTaskName("task"));
        var sequence = TreeNodeDraft.$.produce(d -> d.setName("node"));
        assertThrows(UnsupportedOperationException.class, () -> columns(explicit));
        assertThrows(UnsupportedOperationException.class, () -> columns(sequence));
    }

    @Test
    void rejectsOtherDialectsAndEmbeddedColumns() {
        var task = (ImmutableSpi) TaskDraft.$.produce(d -> d.setTaskName("task"));
        var other = SqlTestClients.forPlanning(DefaultDialect.INSTANCE, new EntityManager(Task.class, Worker.class));
        assertThrows(UnsupportedOperationException.class, () -> InsertColumns.of(other, task, null, false));
        var machine = (ImmutableSpi) MachineDraft.$.produce(d -> d.setSecondaryLocation(null));
        var pg = SqlTestClients.forPlanning(new PostgresDialect(), new EntityManager(Machine.class));
        assertThrows(UnsupportedOperationException.class, () -> InsertColumns.of(pg, machine, null, false));
    }

    private List<String> columns(Object entity) {
        return InsertColumns.of(client, (ImmutableSpi) entity, null, false).shape().getGetters().stream()
                .map(getter -> getter.metadata().getColumnName()).toList();
    }
}
