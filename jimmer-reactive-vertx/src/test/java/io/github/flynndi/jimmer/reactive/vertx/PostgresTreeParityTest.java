package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.vertx.pgclient.spi.PgDriver;
import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.JoinType;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeProps;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PostgresTreeParityTest extends PostgresTestSupport {

    private static final String CREATE =
            "create temporary table tree_node(node_id bigint primary key, name text not null, parent_id bigint)";
    // Reverse sibling order and include one node beyond the requested depth.
    private static final String INSERT = """
            insert into pg_temp.tree_node values
            (1, 'Home', null), (9, 'Clothing', 1), (2, 'Food', 1),
            (18, 'Man', 9), (10, 'Woman', 9), (6, 'Bread', 2), (3, 'Drinks', 2), (4, 'Tea', 3)
            """;
    private static final TreeNodeTable NODE = TreeNodeTable.$;
    private static final TreeNodeFetcher TREE = TreeNodeFetcher.$.name().recursiveChildNodes(
            cfg -> cfg.batch(2).depth(2).filter(args -> args.orderBy(args.getTable().id()))
    );

    @Test
    void fetchesTwoLevelsOnOneConnection(@TempDir Path dir) throws Exception {
        Path reference = JdbcReference.run(getClass(), dir);
        await(pool.query(CREATE).execute());
        await(pool.query(INSERT).execute());
        List<ReactiveConnection> connections = new ArrayList<>();
        List<List<Object>> parameters = new ArrayList<>();
        var client = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(TreeNode.class))
                .setDialect(new PostgresDialect())
                .setConnectionManager(VertxReactiveConnection.manager(pool, PgDriver.INSTANCE))
                .setExecutor((connection, sql, args) -> {
                    connections.add(connection);
                    parameters.add(args);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();
        var roots = await(client.createQuery(NODE)
                .where(NODE.parent(JoinType.LEFT).isNull())
                .select(NODE.fetch(TREE)).execute());

        assertEquals(List.of(List.of(), List.of(1L), List.of(2L, 9L)), parameters);
        connections.forEach(c -> assertSame(connections.getFirst(), c));
        String tree = snapshot(roots, 0);
        assertEquals("[1:Home[2:Food[3:Drinks, 6:Bread], 9:Clothing[10:Woman, 18:Man]]]", tree);
        assertEquals(Files.readString(reference), tree);
    }

    private static String snapshot(List<TreeNode> nodes, int level) {
        return nodes.stream().map(node -> {
            assertEquals(level < 2, ImmutableObjects.isLoaded(node, TreeNodeProps.CHILD_NODES));
            String children = level < 2 ? snapshot(node.childNodes(), level + 1) : "";
            return node.id() + ":" + node.name() + children;
        }).toList().toString();
    }

    public static void main(String[] args) throws Exception {
        var client = JSqlClient.newBuilder()
                .setEntityManager(new EntityManager(TreeNode.class))
                .setDialect(new PostgresDialect()).build();
        try (var con = JdbcReference.connect(); var stmt = con.createStatement()) {
            stmt.execute(CREATE);
            stmt.execute(INSERT);
            var roots = client.createQuery(NODE)
                    .where(NODE.parent(JoinType.LEFT).isNull())
                    .select(NODE.fetch(TREE)).execute(con);
            Files.writeString(Path.of(args[0]), snapshot(roots, 0));
        }
    }
}
