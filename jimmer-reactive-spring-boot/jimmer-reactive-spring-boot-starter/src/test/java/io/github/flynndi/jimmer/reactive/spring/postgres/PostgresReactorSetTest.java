package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.query.TypedBaseQuery;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import reactor.core.publisher.Mono;

class PostgresReactorSetTest extends PostgresTestSupport {

    @Test
    void derivedTablesSubqueriesAndSetBranchesSeeUncommittedRowsInTheSubscriberTransaction() {
        var sql = client(factory, false);
        var u = SysUserTable.$;
        var names = TypedBaseQuery.unionAll(
                sql.createBaseQuery(u).where(u.id().eq(1L)).addSelect(u.account()),
                sql.createBaseQuery(u).where(u.id().eq(2L)).addSelect(u.account())).asBaseTable();
        var selected = sql.createSubQuery(u).where(u.id().gt(1L)).select(u.account());
        var left = sql.createQuery(names).where(names.get_1().in(selected)).select(names.get_1());
        var right = sql.createQuery(u).where(u.id().eq(2L)).select(u.account());
        var distinct = left.union(right).execute();
        var all = left.unionAll(right).execute();
        assertEquals(List.of(), await(all));

        var seed = db.sql("insert into sys_user(id, account) values (1, 'A'), (2, 'B')").then();
        var rows = await(tx.transactional(seed.then(distinct).flatMap(values -> {
            assertEquals(List.of("B"), values);
            return all;
        })));
        assertEquals(List.of("B", "B"), rows);
        assertEquals(List.of("B"), await(distinct));
    }

    @Test
    void recursiveCteRetainsItsDepthAndWeakJoinAcrossSubscriptions() {
        var sql = client(factory, false);
        var node = TreeNodeTable.$;
        await(db.sql("drop view tree_node").then());
        await(db.sql("create table tree_node(node_id bigint primary key, parent_id bigint, name text)").then());
        await(db.sql("insert into tree_node values (1, null, 'root')").then());
        var tree = TypedBaseQuery.unionAllRecursively(
                sql.createBaseQuery(node).where(node.parentId().isNull())
                        .addSelect(node).addSelect(Expression.constant(1)),
                ref -> {
                    var children = sql.createBaseQuery(node, ref, (child, parent) -> child.parentId().eq(parent.get_1().id()));
                    var depth = children.recursive().get_2();
                    return children.where(depth.lt(3)).addSelect(node).addSelect(depth.plus(Expression.constant(1)));
                }).asCteBaseTable();
        var read = sql.createQuery(tree).orderBy(tree.get_2()).select(tree.get_1().id(), tree.get_2()).execute();
        assertEquals(List.of(new Tuple2<>(1L, 1)), await(read));

        var children = db.sql("insert into tree_node values (2,1,'a'), (3,2,'b'), (4,3,'c')").then();
        var expected = List.of(new Tuple2<>(1L, 1), new Tuple2<>(2L, 2), new Tuple2<>(3L, 3));
        assertEquals(expected, await(tx.transactional(children.then(read))));
    }

    @Test
    void incompatibleScopesAndProjectionsFailBeforeSql() {
        var calls = new AtomicInteger();
        var executor = new R2dbcReactiveExecutor((c, statement, args) -> {
            calls.incrementAndGet();
            return ReactiveExecutor.DEFAULT.select(c, statement, args);
        });
        var a = client(factory, false, executor);
        var b = client(factory, false, executor);
        var t = TreeNodeTable.$;
        var ids = a.createQuery(t).select(t.id());
        var other = b.createQuery(t).select(t.id());
        assertThrows(IllegalArgumentException.class, () -> await(Mono.defer(() -> ids.union(other).execute())));
        var idOnly = a.createQuery(t).select(t.fetch(TreeNodeFetcher.$));
        var named = a.createQuery(t).select(t.fetch(TreeNodeFetcher.$.name()));
        assertThrows(IllegalArgumentException.class, () -> await(Mono.defer(() -> idOnly.unionAll(named).execute())));
        assertEquals(0, calls.get());
    }
}
