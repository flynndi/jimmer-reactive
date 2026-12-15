package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeFetcher;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;

class PostgresFetcherConfigTest extends PostgresConfigTestSupport {

    private final TreeNodeTable node = TreeNodeTable.$;

    @BeforeEach
    void createTree() {
        await(db.sql("""
                drop view tree_node;
                create table tree_node(node_id bigint primary key, name text, parent_id bigint);
                insert into tree_node values (1,'A',null), (2,'B',null), (3,'C',null),
                    (11,'a',1), (12,'b',2), (13,'c',3), (21,'leaf',11)
                """).then());
    }

    @Test
    void separateBatchSizesControlParentAndChildSelects() {
        try (var context = application(new Class<?>[] { TreeNode.class },
                "default-reference-fetch-type", "SELECT",
                "default-batch-size", "2", "default-list-batch-size", "1")) {
            var client = context.getBean(ReactorJSqlClient.class);
            var names = TreeNodeFetcher.$.name();
            var children = await(client.createQuery(node).where(node.id().between(11L, 13L)).orderBy(node.id())
                    .select(node.fetch(TreeNodeFetcher.$.parent(names))).execute());
            assertEquals(List.of("A", "B", "C"), children.stream().map(child -> child.parent().name()).toList());
            assertEquals(3, statements.size(), statements::toString);

            statements.clear();
            var parents = await(client.createQuery(node).where(node.id().le(3L)).orderBy(node.id())
                    .select(node.fetch(TreeNodeFetcher.$.childNodes(names))).execute());
            assertEquals(List.of("a", "b", "c"),
                    parents.stream().map(parent -> parent.childNodes().getFirst().name()).toList());
            assertEquals(4, statements.size(), statements::toString);
        }
    }

    @Test
    void stopsAtTheConfiguredJoinDepthThenFetchesTheRemainingParent() {
        try (var context = application(new Class<?>[] { TreeNode.class },
                "default-reference-fetch-type", "JOIN_ALWAYS", "max-join-fetch-depth", "1")) {
            var client = context.getBean(ReactorJSqlClient.class);
            var fields = TreeNodeFetcher.$.parent(TreeNodeFetcher.$.name().parent(TreeNodeFetcher.$.name()));
            var leaf = await(client.createQuery(node).where(node.id().eq(21L)).select(node.fetch(fields)).fetchOne());
            assertEquals("A", leaf.parent().parent().name());
            assertEquals(List.of(1, 0),
                    statements.stream().map(sql -> sql.split(" join ", -1).length - 1).toList(), statements::toString);
        }
    }
}
