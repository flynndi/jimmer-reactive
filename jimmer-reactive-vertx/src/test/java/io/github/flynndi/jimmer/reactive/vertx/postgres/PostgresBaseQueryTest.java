// Jimmer Reactive: Exercise Jimmer's base and recursive query DSL on PostgreSQL.
package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.NumericExpression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.query.TypedBaseQuery;
import org.babyfish.jimmer.sql.ast.table.WeakJoin;
import org.babyfish.jimmer.sql.ast.table.base.BaseTable2;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.ast.tuple.Tuple3;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookTable;

class PostgresBaseQueryTest extends PostgresSaveSupport {

    private void seedBooks() throws Exception {
        await(observer.query("""
                insert into store(name) values ('A'), ('B'), ('C');
                insert into store_book(name, store_id) values
                  ('old', 101), ('a', 101), ('b', 102), ('c', 102), ('d', 103), ('e', 103), ('f', 103)
                """).execute());
    }

    @Test
    void nestedQueriesShareTheBoundClientAndCannotEscapeItsScope() throws Exception {
        seedBooks();
        var sql = client(false);
        var book = StoreBookTable.$;
        var source = await(sql.withConnection(new VertxReactiveConnection(observer), bound -> {
            var names = TypedBaseQuery.unionAll(
                    bound.createBaseQuery(book).where(book.name().eq("a")).addSelect(book.name()),
                    bound.createBaseQuery(book).where(book.name().eq("b")).addSelect(book.name())).asBaseTable();
            var subQuery = bound.createSubQuery(book).where(book.name().ne("a")).select(book.name());
            return bound.createQuery(names).where(names.get_1().in(subQuery)).select(names.get_1())
                    .execute().thenApply(rows -> {
                        assertEquals(List.of("b"), rows);
                        return bound.createBaseQuery(book).addSelect(book.name()).asBaseTable();
                    });
        }));
        var failed = sql.createQuery(source).select(source.get_1()).execute().toCompletableFuture();
        assertInstanceOf(IllegalArgumentException.class, failed.exceptionNow());
    }

    @Test
    void derivedAggregatePreservesParameterAndColumnOrder() throws Exception {
        seedBooks();
        var parameters = new ArrayList<List<Object>>();
        var client = clientBuilder(false).setExecutor((connection, sql, args) -> {
            statements.add(sql);
            parameters.add(args);
            return ReactiveExecutor.DEFAULT.select(connection, sql, args);
        }).build();
        var book = StoreBookTable.$;
        var grouped = client.createBaseQuery(book)
                .where(book.name().ne("old"))
                .groupBy(book.storeId())
                .addSelect(book.storeId())
                .addSelect(book.id().count())
                .asBaseTable();
        var query = client.createQuery(grouped)
                .where(grouped.get_2().gt(1L))
                .orderBy(grouped.get_2().desc())
                .select(grouped.get_1(), grouped.get_2());

        assertTrue(statements.isEmpty());
        assertEquals(List.of(new Tuple2<>(103L, 3L), new Tuple2<>(102L, 2L)), await(query.execute()));
        assertEquals(List.of(List.of("old", 1L)), parameters);
        String sql = statements.getFirst().toLowerCase();
        assertEquals("select tb_1_.c1, tb_1_.c2 from (select tb_2_.store_id c1, count(tb_2_.id) c2 " +
                "from store_book tb_2_ where tb_2_.name <> $1 group by tb_2_.store_id) tb_1_ " +
                "where tb_1_.c2 > $2 order by tb_1_.c2 desc", sql);
    }

    @Test
    void ctesAreDeclaredBeforeTheirConsumers() throws Exception {
        seedBooks();
        var client = client(false);
        var book = StoreBookTable.$;
        var counts = client.createBaseQuery(book)
                .groupBy(book.storeId())
                .addSelect(book.storeId()).addSelect(book.id().count())
                .asCteBaseTable();
        var popular = client.createBaseQuery(counts)
                .where(counts.get_2().ge(3L))
                .addSelect(counts.get_1())
                .asCteBaseTable();
        var result = await(client.createQuery(popular).select(popular.get_1()).execute());
        assertEquals(List.of(103L), result);
        assertEquals(1, statements.size());
        String sql = statements.getFirst().toLowerCase();
        int first = sql.indexOf(" as (");
        int second = sql.indexOf(" as (", first + 1);
        assertTrue(sql.startsWith("with ") && first > 0 && first < sql.indexOf("group by") &&
                sql.indexOf("group by") < second && second < sql.indexOf("$1"), sql);
    }

    public static final class ParentJoin
            implements WeakJoin<TreeNodeTable, BaseTable2<TreeNodeTable, NumericExpression<Integer>>> {

        @Override
        public Predicate on(TreeNodeTable child, BaseTable2<TreeNodeTable, NumericExpression<Integer>> parent) {
            return child.parentId().eq(parent.get_1().id());
        }
    }

    @Test
    void recursiveJoinStopsAtTheRequestedDepthWithClassOrLambda() throws Exception {
        await(observer.query("""
                create table tree_node(node_id bigint primary key, name text, parent_id bigint);
                insert into tree_node values
                    (1, 'root', null), (2, 'child', 1), (3, 'leaf', 2), (4, 'excluded', 3)
                """).execute());
        var client = clientBuilder(false, TreeNode.class).build();
        var node = TreeNodeTable.$;
        for (boolean useClass : List.of(false, true)) {
            statements.clear();
            var tree = TypedBaseQuery.unionAllRecursively(
                    client.createBaseQuery(node).where(node.parentId().isNull())
                            .addSelect(node).addSelect(Expression.constant(1)),
                    ref -> {
                        var children = useClass ? client.createBaseQuery(node, ref, ParentJoin.class)
                                : client.createBaseQuery(node, ref,
                                        (child, parent) -> child.parentId().eq(parent.get_1().id()));
                        var depth = children.recursive().get_2();
                        return children.where(depth.lt(3)).addSelect(node).addSelect(depth.plus(Expression.constant(1)));
                    }).asCteBaseTable();
            var result = await(client.createQuery(tree).orderBy(tree.get_2())
                    .select(tree.get_1().id(), tree.get_1().parentId(), tree.get_2()).execute());
            assertEquals(List.of(new Tuple3<>(1L, null, 1), new Tuple3<>(2L, 1L, 2), new Tuple3<>(3L, 2L, 3)), result);
            assertEquals(1, statements.size());
            assertTrue(statements.getFirst().toLowerCase().startsWith("with recursive "));
        }
    }
}
