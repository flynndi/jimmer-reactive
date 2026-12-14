package org.babyfish.jimmer.sql.ast.impl.query;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.junit.jupiter.api.Test;

class SqlServerQueryPlanTest {

    private final ReactiveJSqlClientImplementor client = SqlTestClients.forPlanning(new SqlServerDialect(),
            new EntityManager(TreeNode.class));
    private final TreeNodeTable node = TreeNodeTable.$;

    @Test
    void appliesTheLockToTheRootBeforeJoinsAndOnlyForTheLockedPlan() {
        var query = MutableRootQueryImpl.forTable(client, node).where(node.id().gt(7L))
                .orderBy(node.id()).select(node.parent().name()).limit(2, 4);
        var plan = QueryPlan.prepare(query.forUpdate(LockMode.UPDATE, LockWait.SKIP_LOCKED));
        assertTrue(plan.sql().contains("from TREE_NODE tb_1_ with(updlock, rowlock, readpast) inner join "), plan.sql());
        assertTrue(plan.sql().endsWith("order by tb_1_.NODE_ID asc offset ? rows fetch next ? rows only"), plan.sql());
        assertEquals(List.of(7L, 4L, 2), plan.variables());
        assertFalse(QueryPlan.prepare(query).sql().contains("updlock"));
        assertThrows(IllegalArgumentException.class,
                () -> QueryPlan.prepare(query.forUpdate(LockMode.UPDATE, LockWait.NO_WAIT)));
    }

    @Test
    void outerLockDoesNotApplyToAPagedSubqueryOfTheSameTable() {
        var other = new TreeNodeTable();
        var ids = client.createSubQuery(other).where(other.name().eq("a")).select(other.id()).limit(2);
        var query = MutableRootQueryImpl.forTable(client, node).where(node.id().in(ids)).select(node.name());
        var plan = QueryPlan.prepare(query.forUpdate());
        String sql = plan.sql();
        assertTrue(sql.contains("with(updlock, rowlock) where "), sql);
        assertEquals(sql.indexOf("updlock"), sql.lastIndexOf("updlock"), sql);
        assertTrue(sql.contains("order by (select null) offset ? rows fetch next ? rows only)"), sql);
        assertEquals(List.of("a", 0L, 2), plan.variables());
    }

    @Test
    void addsFallbackOrderOnlyForPagingWithNoEffectiveSort() {
        var query = MutableRootQueryImpl.forTable(client, node).orderBy(node.id()).select(node.id());
        var probe = QueryPlan.exists(query);
        assertTrue(probe.sql().endsWith("order by (select null) offset ? rows fetch next ? rows only"), probe.sql());
        assertEquals(List.of(0L, 1), probe.variables());
        assertFalse(QueryPlan.prepare(query.limit(1).withoutSortingAndPaging()).sql().contains("order by"));
    }
}
