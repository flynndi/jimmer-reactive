package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.vertx.pgclient.spi.PgDriver;
import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PostgresParentParityTest extends PostgresTestSupport {

    private static final String CREATE =
            "create temporary table tree_node(node_id bigint primary key, name text not null, parent_id bigint)";
    private static final String INSERT = """
            insert into pg_temp.tree_node values (2, 'visible', null), (9, 'hidden', null),
            (11, 'A', 2), (12, 'B', null), (13, 'C', 2), (14, 'D', 9)
            """;
    private static final TreeNodeTable NODE = TreeNodeTable.$;
    private static final TreeNodeFetcher FETCH = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name());
    private static final Filter<TreeNodeProps> FILTER = new Filter<>() {
        @Override
        public void filter(FilterArgs<TreeNodeProps> args) {
            args.where(args.getTable().name().ne("hidden"));
        }
    };

    @Test
    void missingFilteredParentMatchesJdbc(@TempDir Path dir) throws Exception {
        var reference = JdbcReference.run(getClass(), dir);
        await(pool.query(CREATE).execute());
        await(pool.query(INSERT).execute());
        var bindings = new ArrayList<List<Object>>();
        var client = ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(TreeNode.class)).addFilters(FILTER)
                .setConnectionManager(VertxReactiveConnection.manager(pool, PgDriver.INSTANCE))
                .setExecutor((c, sql, args) -> {
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(c, sql, args);
                }).build();
        var nodes = await(client.createQuery(NODE).where(NODE.id().ge(11L))
                .orderBy(NODE.id()).select(NODE.fetch(FETCH)).execute());
        assertEquals(List.of(List.of(11L, "hidden"), List.of(2L, 9L, "hidden")), bindings);
        assertEquals("[11:visible, 12:null, 13:visible, 14:null]", snapshot(nodes));
        assertEquals(Files.readString(reference), snapshot(nodes));
    }

    private static String snapshot(List<TreeNode> rows) {
        return rows.stream().map(row -> {
            assertTrue(ImmutableObjects.isLoaded(row, TreeNodeProps.PARENT));
            return row.id() + ":" + (row.parent() != null ? row.parent().name() : null);
        }).toList().toString();
    }

    public static void main(String[] args) throws Exception {
        var client = JSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(TreeNode.class)).addFilters(FILTER).build();
        try (var con = JdbcReference.connect(); var stmt = con.createStatement()) {
            stmt.execute(CREATE);
            stmt.execute(INSERT);
            var nodes = client.createQuery(NODE).where(NODE.id().ge(11L))
                    .orderBy(NODE.id()).select(NODE.fetch(FETCH)).execute(con);
            Files.writeString(Path.of(args[0]), snapshot(nodes));
        }
    }
}
