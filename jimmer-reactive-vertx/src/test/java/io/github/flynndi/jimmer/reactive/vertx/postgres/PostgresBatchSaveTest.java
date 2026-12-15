package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.core.Future;

class PostgresBatchSaveTest extends PostgresSaveSupport {

    private ReactiveJSqlClient withExecutor(ReactiveExecutor executor) {
        return withExecutor(executor, new PostgresDialect());
    }

    private ReactiveJSqlClient withExecutor(ReactiveExecutor executor, PostgresDialect dialect) {
        return ReactiveJSqlClient.newBuilder().setDialect(dialect)
                .setEntityManager(new EntityManager(Store.class, StoreBook.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool)).setExecutor(executor).build();
    }

    @Test
    void groupsShapesAndReturnsGeneratedOrExplicitIdsInInputOrder() throws Exception {
        List<Integer> sizes = new ArrayList<>();
        Set<ReactiveConnection> connections = Collections.newSetFromMap(new IdentityHashMap<>());
        var dialect = new PostgresDialect() {
            int templates;

            @Override
            public void insertReturning(InsertReturningContext ctx) {
                templates++;
                super.insertReturning(ctx);
            }
        };
        var client = withExecutor(new ReactiveExecutor() {
            @Override
            public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String sql, List<Object> args) {
                throw new AssertionError("Expected a batch");
            }

            @Override
            public CompletionStage<List<ReactiveResultSet>> selectBatch(ReactiveConnection c, String sql,
                    List<List<Object>> args) {
                sizes.add(args.size());
                connections.add(c);
                return ReactiveExecutor.super.selectBatch(c, sql, args);
            }
        }, dialect);
        var first = StoreDraft.$.produce(d -> d.setName("a"));
        var second = StoreDraft.$.produce(d -> d.setName("b").setWebsite(null));
        var third = StoreDraft.$.produce(d -> d.setName("c"));
        var fourth = StoreDraft.$.produce(d -> d.setId(801L).setName("d"));
        var fifth = StoreDraft.$.produce(d -> d.setId(802L).setName("e"));
        var entities = List.of(first, second, third, fourth, fifth);
        var result = await(client.saveEntities(entities, INSERT_ONLY, APPEND));
        assertEquals(5, result.getAffectedRowCount(Store.class));
        assertEquals(List.of(2, 1, 2), sizes);
        assertEquals(3, dialect.templates);
        assertEquals(1, connections.size());
        var rows = await(observer.query("select id, name from store order by name").execute()).iterator();
        for (int i = 0; i < entities.size(); i++) {
            var item = result.getItems().get(i);
            var row = rows.next();
            assertSame(entities.get(i), item.getOriginalEntity());
            assertTrue(item.isAccepted());
            assertEquals(item.getModifiedEntity().id(), row.getLong(0));
            assertEquals(item.getModifiedEntity().name(), row.getString(1));
        }
        assertFalse(rows.hasNext());
    }

    @Test
    void rejectsMalformedReturningResults() {
        var a = StoreDraft.$.produce(d -> d.setName("a"));
        var b = StoreDraft.$.produce(d -> d.setName("b"));
        var supplied = StoreDraft.$.produce(d -> d.setId(7L).setName("explicit"));
        var one = new ReactiveResultSet(List.of(i -> 1L));
        assertRejected(List.of(a, b), List.of(one), "one batch result for each input");
        assertRejected(List.of(a), List.of(one, one), "one batch result for each input");
        assertRejected(List.of(a), List.of(new ReactiveResultSet(List.of())), "one RETURNING row");
        assertRejected(List.of(a), List.of(new ReactiveResultSet(List.of(i -> 1L, i -> 2L))), "one RETURNING row");
        var noColumns = new ReactiveResultSet(List.of(List.of()::get));
        var absentId = assertRejected(List.of(a), List.of(noColumns), "Missing RETURNING ID column");
        assertInstanceOf(IndexOutOfBoundsException.class, absentId.getCause());
        assertRejected(List.of(a), List.of(new ReactiveResultSet(List.of(i -> null))), "non-null bigint ID");
        assertRejected(List.of(a), List.of(new ReactiveResultSet(List.of(i -> "1"))), "non-null bigint ID");
        assertRejected(List.of(supplied), List.of(one), "different ID");
    }

    private ExecutionException assertRejected(List<Store> entities, List<ReactiveResultSet> rows, String reason) {
        var client = withExecutor(new ReactiveExecutor() {
            public CompletionStage<ReactiveResultSet> select(ReactiveConnection c, String sql, List<Object> args) {
                throw new AssertionError("Expected a batch");
            }

            public CompletionStage<List<ReactiveResultSet>> selectBatch(ReactiveConnection c, String sql,
                    List<List<Object>> args) {
                return CompletableFuture.completedFuture(rows);
            }
        });
        var failure = assertThrows(CompletionException.class,
                () -> client.saveEntitiesCommand(entities).setMode(INSERT_ONLY).execute().toCompletableFuture().join());
        var error = assertInstanceOf(ExecutionException.class, failure.getCause());
        assertTrue(error.getMessage().contains(reason), error::getMessage);
        return error;
    }

    @Test
    void rejectsRepeatedAssignedIdsBeforeTheFirstShapeWrites() throws Exception {
        var sameId = StoreDraft.$.produce(d -> d.setId(500L).setName("duplicate"));
        var differentShape = StoreDraft.$.produce(sameId, d -> d.setWebsite(null));
        var duplicate = assertThrows(CompletionException.class, () -> client(false)
                .saveEntities(List.of(sameId, differentShape), INSERT_ONLY, APPEND).toCompletableFuture().join());
        assertInstanceOf(IllegalArgumentException.class, duplicate.getCause());
        assertEquals(0, await(observer.query("select id from store").execute()).size());
    }

    @Test
    void laterFailingShapeHonorsTheCallersTransaction() throws Exception {
        await(observer.query("insert into store(id,name) overriding system value values (500,'existing')").execute());
        var fresh = StoreDraft.$.produce(d -> d.setName("first"));
        var conflict = StoreDraft.$.produce(d -> d.setId(500L).setName("collision"));
        var last = StoreDraft.$.produce(d -> d.setName("last").setWebsite(null));
        var batch = List.of(fresh, conflict, last);
        var client = client(false);

        assertThrows(java.util.concurrent.ExecutionException.class,
                () -> await(pool.withTransaction(
                        raw -> Future.fromCompletionStage(client.withConnection(new VertxReactiveConnection(raw),
                                bound -> bound.saveEntities(batch, INSERT_ONLY, APPEND))))));
        assertEquals(1, await(observer.query("select id from store").execute()).size());

        var tx = await(observer.begin());
        try {
            var translated = assertThrows(CompletionException.class,
                    () -> client.withConnection(new VertxReactiveConnection(observer), bound -> bound.saveEntitiesCommand(batch)
                            .setMode(INSERT_ONLY).setConstraintViolationTranslatable(true).execute()).toCompletableFuture()
                            .join());
            assertInstanceOf(UniqueConstraintViolation.class, translated.getCause());
            assertEquals(1, await(observer.query("select id from store").execute()).size());
        } finally {
            await(tx.rollback());
        }

        var error = assertThrows(CompletionException.class,
                () -> client.saveEntities(batch, INSERT_ONLY, APPEND).toCompletableFuture().join());
        assertTrue(error.getCause().getMessage().contains("23505"), error::getMessage);
        assertEquals(List.of("existing", "first"), await(observer.query("select name from store order by name")
                .execute()).stream().map(r -> r.getString(0)).toList());
    }
}
