package org.babyfish.jimmer.sql.ast.impl.mutation;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.dialect.DefaultDialect;
import org.babyfish.jimmer.sql.dialect.OracleDialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeDraft;
import org.babyfish.jimmer.sql.model.embedded.Machine;
import org.babyfish.jimmer.sql.model.embedded.MachineDraft;
import org.babyfish.jimmer.sql.model.wild.Task;
import org.babyfish.jimmer.sql.model.wild.TaskDraft;
import org.babyfish.jimmer.sql.model.wild.Worker;
import org.babyfish.jimmer.sql.model.wild.dto.TaskInput;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

class InsertColumnsTest {

    private final ReactiveJSqlClientImplementor client = SqlTestClients.forPlanning(new PostgresDialect(),
            new EntityManager(Task.class, Worker.class, TreeNode.class));

    @Test
    void omitsGeneratedKeyAndUnloadedFieldsButKeepsExplicitNull() {
        var input = new TaskInput();
        input.setTaskName("task");
        assertEquals(List.of("NAME"), columns(input.toEntity()));
        input.setOwnerId(null);
        assertEquals(List.of("NAME", "OWNER_ID"), columns(input.toEntity()));
    }

    @Test
    void reservesTheSequenceColumnAndRespectsTheAssignedIdPolicy() {
        var explicit = TaskDraft.$.produce(d -> d.setId(7).setTaskName("task"));
        var sequence = TreeNodeDraft.$.produce(d -> d.setName("node"));
        assertThrows(UnsupportedOperationException.class, () -> columns(explicit));
        assertEquals(List.of("NODE_ID", "NAME"), columns(sequence));
        var plan = InsertPlan.prepare(client, (ImmutableSpi) sequence);
        assertEquals("select nextval('tree_node_id_seq')", plan.sequenceSql());
        assertEquals(List.of(41L, "node"), plan.withSequenceId(41L).variables());
    }

    @Test
    void oracleUsesTheSequenceValueAsTheFirstInsertBinding() {
        var oracle = SqlTestClients.forPlanning(new OracleDialect(), new EntityManager(TreeNode.class));
        var input = TreeNodeDraft.$.produce(d -> d.setName("node"));
        var plan = InsertPlan.prepare(oracle, (ImmutableSpi) input);
        assertEquals("select tree_node_id_seq.nextval from dual", plan.sequenceSql());
        assertEquals("insert into TREE_NODE(NODE_ID, NAME) values(?, ?)", plan.sql());
        assertFalse(plan.returnsRows());
        var bound = plan.withSequenceId(41L);
        assertEquals(List.of(41L, "node"), bound.variables());
        assertEquals(41L, bound.assignedId());
        assertNull(bound.sequenceSql());
    }

    @Test
    void oraclePreservesTheCaseOfQuotedKeyColumnNames() {
        assertEquals("BOOK_ID", OracleDialect.generatedKeyColumn("book_id"));
        assertEquals("BookId", OracleDialect.generatedKeyColumn("\"BookId\""));
        assertThrows(IllegalArgumentException.class, () -> OracleDialect.generatedKeyColumn("rowid"));
        assertThrows(IllegalArgumentException.class, () -> OracleDialect.generatedKeyColumn("\" \""));
    }

    @Test
    void rendersPlainInsertsAndStillRejectsEmbeddedColumns() {
        var task = (ImmutableSpi) TaskDraft.$.produce(d -> d.setTaskName("task"));
        var other = SqlTestClients.forPlanning(DefaultDialect.INSTANCE, new EntityManager(Task.class, Worker.class));
        var plan = InsertPlan.prepare(other, task);
        assertEquals("insert into TASK(NAME) values(?)", plan.sql());
        assertFalse(plan.returnsRows());
        assertEquals(List.of("task"), plan.variables());
        assertEquals(List.of(plan.sql().indexOf('?') + 1), plan.variablePositions());
        assertEquals("ID", plan.idColumn());
        var explicit = TaskDraft.$.produce(d -> d.setId(7).setTaskName("task"));
        var assigned = InsertPlan.prepare(other, (ImmutableSpi) explicit);
        assertEquals(7L, assigned.assignedId());
        assertEquals(List.of(7L, "task"), assigned.variables());
        var machine = (ImmutableSpi) MachineDraft.$.produce(d -> d.setSecondaryLocation(null));
        var pg = SqlTestClients.forPlanning(new PostgresDialect(), new EntityManager(Machine.class));
        assertThrows(UnsupportedOperationException.class, () -> InsertColumns.of(pg, machine, null, false));
    }

    private List<String> columns(Object entity) {
        return InsertColumns.of(client, (ImmutableSpi) entity, null, false).shape().getGetters().stream()
                .map(getter -> getter.metadata().getColumnName()).toList();
    }
}
