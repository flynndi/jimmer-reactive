package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.vertx.pgclient.spi.PgDriver;
import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.JSqlClient;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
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

    private final List<String> statements = new ArrayList<>();
    private final List<List<Object>> bindings = new ArrayList<>();

    private ReactiveJSqlClient client() throws Exception {
        await(pool.query(CREATE).execute());
        await(pool.query(INSERT).execute());
        return ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(TreeNode.class)).addFilters(FILTER)
                .setConnectionManager(VertxReactiveConnection.manager(pool, PgDriver.INSTANCE))
                .setExecutor((c, sql, args) -> {
                    statements.add(sql);
                    bindings.add(args);
                    return ReactiveExecutor.DEFAULT.select(c, sql, args);
                }).build();
    }

    @Test
    void missingFilteredParentMatchesJdbc(@TempDir Path dir) throws Exception {
        var reference = JdbcReference.run(getClass(), dir);
        var client = client();
        var nodes = await(client.createQuery(NODE).where(NODE.id().ge(11L))
                .orderBy(NODE.id()).select(NODE.fetch(FETCH)).execute());
        assertEquals(List.of(List.of(11L, "hidden"), List.of(2L, 9L, "hidden")), bindings);
        assertEquals("[11:visible, 12:null, 13:visible, 14:null]", snapshot(nodes));
        assertEquals(Files.readString(reference), snapshot(nodes));
    }

    @Test
    void joinedParentsRespectGlobalFiltersAndLeaveOneBatchForChildren() throws Exception {
        var client = client();
        for (var mode : List.of(ReferenceFetchType.JOIN_ALWAYS, ReferenceFetchType.JOIN_IF_NO_CACHE)) {
            var joined = TreeNodeFetcher.$.parent(mode, TreeNodeFetcher.$.name());
            statements.clear();
            var rows = await(client.createQuery(NODE).where(NODE.id().ge(11L))
                    .orderBy(NODE.id()).select(NODE.fetch(joined)).execute());
            assertEquals("[11:visible, 12:null, 13:visible, 14:null]", snapshot(rows));
            assertEquals(1, statements.size());
            assertTrue(statements.getFirst().contains(" join "), statements::toString);

            statements.clear();
            var both = joined.childNodes(TreeNodeFetcher.$.name());
            rows = await(client.createQuery(NODE).orderBy(NODE.id()).select(NODE.fetch(both)).execute());
            assertEquals(2, statements.size());
            assertEquals(List.of("A", "C"), rows.getFirst().childNodes().stream().map(TreeNode::name).toList());
            assertEquals("visible", rows.get(1).parent().name());
            assertTrue(rows.get(1).childNodes().isEmpty());
        }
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
