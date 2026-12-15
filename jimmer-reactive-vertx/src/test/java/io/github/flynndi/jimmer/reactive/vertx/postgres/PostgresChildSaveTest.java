package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.*;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionException;

import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.pgclient.PgException;

class PostgresChildSaveTest extends PostgresSaveSupport {

    @Test
    void insertsTheParentBeforeItsChildren() throws Exception {
        var store = StoreDraft.$.produce(d -> d.setName("branch")
                .addIntoBooks(b -> b.setName("first")).addIntoBooks(b -> b.setName("second")));
        var saved = await(client(false).save(store, INSERT_ONLY, APPEND));
        assertSame(store, saved.getOriginalEntity());
        assertEquals(1, saved.getAffectedRowCount(Store.class));
        assertEquals(2, saved.getAffectedRowCount(StoreBook.class));
        var modified = saved.getModifiedEntity();
        var rows = await(observer.query("select id, store_id from store_book order by id").execute()).iterator();
        for (var child : modified.books()) {
            var row = rows.next();
            assertEquals(row.getLong(0), child.id());
            assertEquals(row.getLong(1), modified.id());
            assertEquals(modified.id(), child.store().id());
        }
        assertFalse(rows.hasNext());
    }

    @Test
    void failingChildPreventsSchedulingTheRemainingSiblings() throws Exception {
        var store = StoreDraft.$.produce(d -> d.setName("branch")
                .addIntoBooks(b -> b.setName("same")).addIntoBooks(b -> b.setName("same"))
                .addIntoBooks(b -> b.setName("last")));
        assertThrows(CompletionException.class,
                () -> client(false).save(store, INSERT_ONLY, APPEND).toCompletableFuture().join());
        assertEquals(3, statements.size());
        var children = await(observer.query("select name from store_book").execute());
        assertEquals(1, children.size());
        assertEquals("same", children.iterator().next().getString(0));
    }

    @Test
    void replacesOnlyMissingChildrenAndLeavesAnUnloadedCollectionAlone() throws Exception {
        var client = folders();
        var root = FolderDraft.$.produce(d -> d.setId(1L).setName("renamed"));
        await(client.save(root, UPDATE_ONLY, REPLACE));
        assertEquals(2, await(observer.query("select id from folder where parent_id=1").execute()).size());
        var replacement = FolderDraft.$.produce(d -> d.setId(1L)
                .addIntoChildren(c -> c.setId(3L)).addIntoChildren(c -> c.setName("new")));
        var saved = await(client.save(replacement, UPDATE_ONLY, REPLACE));
        assertEquals(2, saved.getAffectedRowCount(Folder.class));
        assertEquals(List.of(3L, 5L), saved.getModifiedEntity().children().stream().map(Folder::id).toList());
        var detached = await(observer.query("select id from folder where parent_id is null order by id").execute());
        assertEquals(List.of(1L, 2L, 4L), detached.stream().map(r -> r.getLong(0)).toList());
    }

    @Test
    void competingReplacementWaitsForTheParentLock() throws Exception {
        var client = folders();
        var replacement = FolderDraft.$.produce(d -> d.setId(1L).setChildren(List.of()));
        var owner = await(observer.begin());
        try {
            await(client.withConnection(new VertxReactiveConnection(observer),
                    bound -> bound.save(replacement, UPDATE_ONLY, REPLACE)));
            var other = await(pool.getConnection());
            try {
                var contender = await(other.begin());
                try {
                    await(other.query("set local lock_timeout = '250ms'").execute());
                    var conflict = assertThrows(CompletionException.class,
                            () -> client
                                    .withConnection(new VertxReactiveConnection(other),
                                            bound -> bound.save(replacement, UPDATE_ONLY, REPLACE))
                                    .toCompletableFuture().join());
                    assertEquals("55P03", assertInstanceOf(PgException.class, conflict.getCause()).getSqlState());
                } finally {
                    await(contender.rollback());
                }
            } finally {
                await(other.close());
            }
        } finally {
            await(owner.rollback());
        }
        assertEquals(2, await(client.save(replacement, UPDATE_ONLY, REPLACE)).getAffectedRowCount(Folder.class));
    }

    @Test
    void mergeRetainsOmittedChildrenWhileReplaceDetachesThem() throws Exception {
        var client = folders();
        var input = FolderDraft.$.produce(d -> d.setId(1L).addIntoChildren(c -> c.setId(2L)));
        assertEquals(0, transaction(client, sql -> sql.save(input, UPDATE_ONLY, MERGE)).getTotalAffectedRowCount());
        assertEquals(2, await(observer.query("select id from folder where parent_id=1").execute()).size());
        assertEquals(1, transaction(client, sql -> sql.save(input, UPDATE_ONLY, REPLACE)).getTotalAffectedRowCount());
        assertEquals(2L,
                await(observer.query("select id from folder where parent_id=1").execute()).iterator().next().getLong(0));
    }

    @Test
    void mergeUpdatesAndInsertsInTheParentsTransaction() throws Exception {
        var client = client(true);
        await(observer.query("insert into store(name) values ('branch')").execute());
        await(observer.query("insert into store_book(name, store_id) values ('one',101),('two',101)").execute());
        var input = StoreDraft.$.produce(d -> d.setId(101L).setName("changed")
                .addIntoBooks(b -> b.setId(501L).setName("renamed")).addIntoBooks(b -> b.setName("three")));
        var result = transaction(client, sql -> sql.save(input, UPDATE_ONLY, MERGE));
        assertEquals(1, result.getAffectedRowCount(Store.class));
        assertEquals(2, result.getAffectedRowCount(StoreBook.class));
        assertEquals(503L, result.getModifiedEntity().books().getLast().id());
        assertEquals(101L, result.getModifiedEntity().books().getFirst().store().id());
        var conflict = StoreDraft.$.produce(d -> d.setId(101L).setName("rolled back")
                .addIntoBooks(b -> b.setId(501L).setName("lost")).addIntoBooks(b -> b.setName("two")));
        var failure = assertThrows(Exception.class, () -> transaction(client, sql -> sql.save(conflict, UPDATE_ONLY, MERGE)));
        assertTrue(failure.toString().contains("duplicate key"), failure::toString);
        assertEquals("changed", await(observer.query("select name from store").execute()).iterator().next().getString(0));
        var rows = await(observer.query("select name from store_book where store_id=101 order by id").execute());
        assertEquals(List.of("renamed", "two", "three"), rows.stream().map(row -> row.getString(0)).toList());
    }

    @Test
    void missingPatchTargetIsDetectedBeforeAnEarlierInsertStarts() throws Exception {
        await(observer.query("insert into store(name) values ('branch')").execute());
        var input = StoreDraft.$.produce(d -> d.setId(101L)
                .addIntoBooks(b -> b.setName("must not run"))
                .addIntoBooks(b -> b.setId(999L).setName("missing")));
        var failure = assertThrows(CompletionException.class,
                () -> client(false).save(input, UPDATE_ONLY, MERGE).toCompletableFuture().join());
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertTrue(statements.stream().noneMatch(sql -> sql.startsWith("insert")));
    }

    private ReactiveJSqlClient folders() throws Exception {
        await(observer.query("create table folder (id bigint generated always as identity primary key, " +
                "name text not null, parent_id bigint references folder)").execute());
        await(observer.query("insert into folder(name, parent_id) values ('root',null),('one',1),('two',1),('other',null)")
                .execute());
        return ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Folder.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool)).build();
    }
}
