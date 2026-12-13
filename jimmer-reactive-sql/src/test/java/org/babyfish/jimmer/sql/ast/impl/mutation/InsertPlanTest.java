package org.babyfish.jimmer.sql.ast.impl.mutation;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.wild.Task;
import org.babyfish.jimmer.sql.model.wild.TaskDraft;
import org.babyfish.jimmer.sql.model.wild.TaskProps;
import org.babyfish.jimmer.sql.model.wild.Worker;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

class InsertPlanTest {

    private static ReactiveJSqlClientImplementor client(PostgresDialect dialect) {
        return SqlTestClients.forPlanning(dialect, new EntityManager(Task.class, Worker.class));
    }

    private final ReactiveJSqlClientImplementor client = client(new PostgresDialect());

    @Test
    void compactInsertRecordsTypedNullAndParameterPositions() {
        var task = TaskDraft.$.produce(d -> d.setTaskName("task").setOwner(null));
        var plan = InsertPlan.prepare(client, (ImmutableSpi) task);
        assertEquals("insert into TASK(NAME, OWNER_ID) values(?, ?) returning ID", plan.sql());
        assertEquals(List.of("task", new DbLiteral.DbNull(long.class)), plan.variables());
        assertEquals(List.of(plan.sql().indexOf('?') + 1, plan.sql().lastIndexOf('?') + 1), plan.variablePositions());
        assertNull(new BatchSqlBuilder(client).rawVariable(1L).build().get_3());
        assertThrows(UnsupportedOperationException.class, plan.variables()::clear);
        assertThrows(UnsupportedOperationException.class, plan.variablePositions()::clear);
    }

    @Test
    void delegatesReturningSqlToTheConfiguredDialect() {
        var dialect = new PostgresDialect() {
            @Override
            public void insertReturning(InsertReturningContext ctx) {
                super.insertReturning(ctx.sql("/* dialect */ "));
            }
        };
        var task = TaskDraft.$.produce(d -> d.setTaskName("task").applyOwner(w -> w.setName("New")));
        var plan = InsertPlan.prepare(client(dialect), (ImmutableSpi) task, TaskProps.OWNER.unwrap())
                .withForeignKey(42L);
        assertEquals("/* dialect */ insert into TASK(NAME, OWNER_ID) values(?, ?) returning ID", plan.sql());
        assertEquals(List.of("task", 42L), plan.variables());
        assertEquals(List.of(plan.sql().indexOf('?') + 1, plan.sql().lastIndexOf('?') + 1), plan.variablePositions());
    }

    @Test
    void literalNullInABatchExpressionCarriesItsType() {
        var builder = BatchSqlBuilder.withVariablePositions(client);
        var nil = new DbLiteral.DbNull(String[].class);
        builder.rawVariable(nil).sql(", ").rawVariable("next");
        var result = builder.build();
        assertEquals("?::text[], ?", result.get_1());
        assertEquals(List.of(nil, "next"), result.get_2().variables(null));
        assertEquals(List.of(9, 12), result.get_3());
    }

    @Test
    void offsetsIncludeParameterSuffixes() {
        var dialect = new PostgresDialect() {
            @Override
            public String jdbcParameter(Class<?> type) {
                return type == String.class ? "?::text" : "?::bigint";
            }
        };
        var task = TaskDraft.$.produce(d -> d.setTaskName("task").setOwnerId(42L));
        var plan = InsertPlan.prepare(client(dialect), (ImmutableSpi) task);
        assertEquals(List.of("task", 42L), plan.variables());
        assertTrue(plan.sql().substring(0, plan.variablePositions().get(0)).endsWith("?::text"));
        assertTrue(plan.sql().substring(0, plan.variablePositions().get(1)).endsWith("?::bigint"));
    }

    @Test
    void pendingKeyCannotLeakIntoBindings() {
        var task = (ImmutableSpi) TaskDraft.$.produce(d -> d.setTaskName("task").applyOwner(w -> w.setName("New")));
        assertThrows(IllegalArgumentException.class, () -> InsertPlan.prepare(client, task));
        var pending = InsertPlan.prepare(client, task, TaskProps.OWNER.unwrap());
        assertThrows(IllegalStateException.class, pending::variables);
        var bound = pending.withForeignKey(42);
        assertEquals(List.of("task", 42L), bound.variables());
        assertThrows(IllegalStateException.class, () -> bound.withForeignKey(43));
        assertThrows(IllegalStateException.class, pending::variables);
    }
}
