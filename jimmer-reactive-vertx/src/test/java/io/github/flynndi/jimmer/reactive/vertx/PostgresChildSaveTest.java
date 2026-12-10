package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.pgclient.PgException;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletionException;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.*;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.*;
import static org.junit.jupiter.api.Assertions.*;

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
        assertThrows(CompletionException.class, () ->
                client(false).save(store, INSERT_ONLY, APPEND).toCompletableFuture().join());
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
            await(client.withConnection(new VertxReactiveConnection(observer), bound -> bound.save(replacement, UPDATE_ONLY, REPLACE)));
            var other = await(pool.getConnection());
            try {
                var contender = await(other.begin());
                try {
                    await(other.query("set local lock_timeout = '250ms'").execute());
                    var conflict = assertThrows(CompletionException.class, () ->
                            client.withConnection(new VertxReactiveConnection(other), bound ->
                                    bound.save(replacement, UPDATE_ONLY, REPLACE)).toCompletableFuture().join());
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

    private ReactiveJSqlClient folders() throws Exception {
        await(observer.query("create table folder (id bigint generated always as identity primary key, " +
                "name text not null, parent_id bigint references folder)").execute());
        await(observer.query("insert into folder(name, parent_id) values ('root',null),('one',1),('two',1),('other',null)").execute());
        return ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Folder.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool)).build();
    }
}
