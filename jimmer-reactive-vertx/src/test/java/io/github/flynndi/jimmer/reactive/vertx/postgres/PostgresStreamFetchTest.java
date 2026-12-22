package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.function.Function;

import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.model.dto.FlatTreeNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNode;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeFetcher;
import org.babyfish.jimmer.sql.model.provider.ResolverNodeTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.testing.ManualSubscriber;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.vertx.core.Future;

class PostgresStreamFetchTest extends PostgresTestSupport implements ReactiveConnectionManager, ReactiveExecutor {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private final List<List<Object>> bindings = new ArrayList<>();
    private ReactiveConnection transaction;
    private int leases;
    private int cursors;

    @Test
    void convertsTheTupleDtoAfterLoadingTheSharedParent() throws Exception {
        var client = client(TreeNode.class, "tree_node", "node_id");
        var node = TreeNodeTable.$;
        var query = client.createQuery(node).where(node.id().ge(2L)).orderBy(node.id())
                .select(node.id(), node.fetch(FlatTreeNode.class));
        verify(query, tuple -> tuple.get_2().getParentName(), "root");
    }

    @Test
    void theResolverQueriesEachJoinedOwnerOncePerBatch() throws Exception {
        var client = client(ResolverNode.class, "resolver_node", "id");
        var node = ResolverNodeTable.$;
        var fields = ResolverNodeFetcher.$.name().parent(ReferenceFetchType.JOIN_ALWAYS, ResolverNodeFetcher.$.label());
        var query = client.createQuery(node).where(node.id().ge(2L)).orderBy(node.id()).select(node.fetch(fields));
        verify(query, row -> row.parent().label(), "ROOT");
    }

    private ReactiveJSqlClient client(Class<?> type, String table, String id) throws Exception {
        await(pool.query("create temporary table " + table + "(" + id + " bigint primary key, name text, parent_id bigint)")
                .execute());
        await(pool.query("insert into pg_temp." + table +
                " values (1,'root',null),(2,'a',1),(3,'b',1),(4,'c',1)").execute());
        return ReactiveJSqlClient.newBuilder().setEntityManager(new EntityManager(type))
                .setDialect(new VertxPostgresDialect()).setConnectionManager(this).setExecutor(this).build();
    }

    private <T> void verify(ReactiveTypedRootQuery<T> query, Function<T, String> parentName, String name) throws Exception {
        var expected = await(query.execute());
        assertEquals(List.of(name, name, name), expected.stream().map(parentName).toList());
        assertEquals(List.of(List.of(2L), List.of(1L)), bindings);
        var publisher = query.stream(2);
        for (int demand : List.of(2, 1)) {
            bindings.clear();
            leases = cursors = 0;
            var sink = new ManualSubscriber<T>();
            publisher.subscribe(sink);
            try {
                sink.request(demand);
                assertEquals(expected.subList(0, demand), sink.awaitItems(demand, TIMEOUT));
                assertEquals(List.of(List.of(1L)), bindings);
                if (demand == 1) {
                    sink.request(1);
                    sink.awaitItems(2, TIMEOUT);
                    assertEquals(2, bindings.size());
                }
                // A short final batch must still be assembled after the root cursor reaches EOF.
                sink.request(Long.MAX_VALUE);
                sink.awaitTerminal(TIMEOUT);
                assertNull(sink.failure());
                var actual = sink.awaitItems(3, TIMEOUT);
                assertEquals(expected, actual);
                assertEquals(List.of(name, name, name), actual.stream().map(parentName).toList());
                assertEquals(1, leases);
                assertEquals(1, cursors);
                assertEquals(demand == 2 ? 2 : 3, bindings.size());
                bindings.forEach(ids -> assertEquals(List.of(1L), ids));
            } finally {
                if (sink.terminals() == 0)
                    sink.cancel();
            }
        }
    }

    @Override
    public <R> CompletionStage<R> execute(Function<ReactiveConnection, CompletionStage<R>> work) {
        return pool.<R> withTransaction(raw -> {
            leases++;
            transaction = new VertxReactiveConnection(raw);
            return Future.fromCompletionStage(work.apply(transaction));
        }).toCompletionStage();
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(ReactiveConnection db, String sql, List<Object> args) {
        assertSame(transaction, db);
        assertTrue(db.isTransactionActive());
        bindings.add(args);
        return ReactiveExecutor.DEFAULT.select(db, sql, args);
    }

    @Override
    public CompletionStage<Void> stream(ReactiveConnection db, String sql, List<Object> args, int batchSize,
            Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
        assertSame(transaction, db);
        cursors++;
        return ReactiveExecutor.DEFAULT.stream(db, sql, args, batchSize, subscriber);
    }
}
