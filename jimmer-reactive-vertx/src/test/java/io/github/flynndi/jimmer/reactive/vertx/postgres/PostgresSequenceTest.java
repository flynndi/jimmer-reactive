package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeDraft;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;

class PostgresSequenceTest extends PostgresSaveSupport {

    @Test
    void onlyUnassignedIdsConsumeTheSessionSequence() throws Exception {
        await(observer.query("create temporary sequence tree_node_id_seq start with 41").execute());
        await(observer.query("create temporary table tree_node(node_id bigint primary key, name text not null)").execute());
        var client = clientBuilder(false, TreeNode.class).build();
        var connection = new VertxReactiveConnection(observer);
        var input = TreeNodeDraft.$.produce(d -> d.setName("generated"));
        var generated = await(client.withConnection(connection,
                bound -> bound.saveCommand(input).setMode(INSERT_ONLY).execute()));
        assertEquals(41L, generated.getModifiedEntity().id());
        assertEquals(2, statements.size());
        assertEquals("select nextval('tree_node_id_seq')", statements.getFirst());

        var explicit = TreeNodeDraft.$.produce(d -> d.setId(7L).setName("assigned"));
        var assigned = await(client.withConnection(connection,
                bound -> bound.saveCommand(explicit).setMode(INSERT_ONLY).execute()));
        assertEquals(7L, assigned.getModifiedEntity().id());
        assertEquals(3, statements.size());
        var rows = await(observer.query("select node_id, name from pg_temp.tree_node order by node_id").execute());
        assertEquals(2, rows.size());
        var iterator = rows.iterator();
        assertEquals("assigned", iterator.next().getString(1));
        assertEquals("generated", iterator.next().getString(1));
        assertEquals(41L, await(observer.query("select last_value from pg_temp.tree_node_id_seq").execute())
                .iterator().next().getLong(0));
    }
}
