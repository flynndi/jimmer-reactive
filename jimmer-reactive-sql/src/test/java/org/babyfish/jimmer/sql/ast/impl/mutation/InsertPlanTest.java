package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.wild.Task;
import org.babyfish.jimmer.sql.model.wild.TaskDraft;
import org.babyfish.jimmer.sql.model.wild.TaskProps;
import org.babyfish.jimmer.sql.model.wild.Worker;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class InsertPlanTest {

    private static JSqlClientImplementor client(PostgresDialect dialect, SqlFormatter formatter) {
        return (JSqlClientImplementor) JSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Task.class, Worker.class))
                .setDialect(dialect).setSqlFormatter(formatter).build();
    }

    private final JSqlClientImplementor client = client(new PostgresDialect(), SqlFormatter.SIMPLE);

    @Test
    void compactInsertRecordsEveryParameterWithoutChangingJdbcDefaults() {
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
        var plan = InsertPlan.prepare(client(dialect, SqlFormatter.SIMPLE), (ImmutableSpi) task, TaskProps.OWNER.unwrap())
                .withForeignKey(42L);
        assertEquals("/* dialect */ insert into TASK(NAME, OWNER_ID) values(?, ?) returning ID", plan.sql());
        assertEquals(List.of("task", 42L), plan.variables());
        assertEquals(List.of(plan.sql().indexOf('?') + 1, plan.sql().lastIndexOf('?') + 1), plan.variablePositions());
    }

    @Test
    void offsetsIncludeParameterSuffixes() {
        var dialect = new PostgresDialect() {
            @Override public String jdbcParameter(Class<?> type) {
                return type == String.class ? "?::text" : "?::bigint";
            }
        };
        var task = TaskDraft.$.produce(d -> d.setTaskName("task").setOwnerId(42L));
        var plan = InsertPlan.prepare(client(dialect, SqlFormatter.PRETTY), (ImmutableSpi) task);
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
