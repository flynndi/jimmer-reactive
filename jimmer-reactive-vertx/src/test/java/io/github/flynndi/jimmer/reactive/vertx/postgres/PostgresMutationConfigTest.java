package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionException;

import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;

class PostgresMutationConfigTest extends PostgresSaveSupport {

    @ParameterizedTest
    @CsvSource({ "NONE,false,false", "FAKE,true,false", "FAKE,false,true", "ALL,true,true" })
    void checksIdOnlyTargetsAccordingToTheMappedForeignKey(IdOnlyTargetCheckingLevel level, boolean realKey,
            boolean checksTarget) throws Exception {
        await(observer
                .query("create table folder(id bigint generated always as identity primary key, name text, parent_id bigint)")
                .execute());
        var client = clientBuilder(false, Folder.class)
                .setIdOnlyTargetCheckingLevel(level).setForeignKeyEnabledByDefault(realKey).build();
        var target = FolderDraft.$.produce(d -> d.setId(919L));
        var input = FolderDraft.$.produce(d -> d.setName("new").setParent(target));
        var saved = client.save(input, INSERT_ONLY, APPEND);
        if (checksTarget) {
            var error = assertThrows(CompletionException.class, () -> saved.toCompletableFuture().join());
            var violation = assertInstanceOf(SaveException.IllegalTargetId.class, error.getCause());
            assertEquals(List.of(919L), List.copyOf(violation.getTargetIds()));
            assertEquals(0, await(observer.query("select id from folder").execute()).size());
        } else {
            assertEquals(1, await(saved).getAffectedRowCount(Folder.class));
        }
    }

    @Test
    void defaultActionChecksOrLeavesOmittedChildrenInPlace() throws Exception {
        insertOwnedBook();
        var replacement = StoreDraft.$.produce(d -> d.setId(101L).setBooks(List.of()));
        var checked = client(false).save(replacement, UPDATE_ONLY, REPLACE);
        var error = assertThrows(CompletionException.class, () -> checked.toCompletableFuture().join());
        assertInstanceOf(SaveException.CannotDissociateTarget.class, error.getCause());

        var lax = clientBuilder(false).setDefaultDissociateActionCheckable(false).build();
        var saved = await(lax.saveCommand(replacement).setMode(UPDATE_ONLY)
                .execute(StoreFetcher.$.books(StoreBookFetcher.$.name())));
        assertEquals(List.of("owned"), saved.getModifiedEntity().books().stream().map(StoreBook::name).toList());
        assertEquals(0, saved.getAffectedRowCount(StoreBook.class));
    }

    @Test
    void movingAnExistingChildRequiresPermission() throws Exception {
        insertOwnedBook();
        var target = StoreDraft.$.produce(d -> d.setId(102L).addIntoBooks(c -> c.setId(501L)));
        var refused = client(false).save(target, UPDATE_ONLY, APPEND);
        var error = assertThrows(CompletionException.class, () -> refused.toCompletableFuture().join());
        assertInstanceOf(SaveException.TargetIsNotTransferable.class, error.getCause());

        var client = clientBuilder(false).setTargetTransferable(true).build();
        var writer = await(pool.getConnection());
        try {
            var tx = await(writer.begin());
            await(client.withConnection(new VertxReactiveConnection(writer), bound -> bound.save(target, UPDATE_ONLY, APPEND)));
            assertEquals(102L, await(writer.query("select store_id from store_book").execute()).iterator().next().getLong(0));
            assertEquals(101L, await(observer.query("select store_id from store_book").execute()).iterator().next().getLong(0));
            await(tx.rollback());
        } finally {
            await(writer.close());
        }
        assertEquals(1, await(client.save(target, UPDATE_ONLY, APPEND)).getAffectedRowCount(StoreBook.class));
        assertEquals(102L, await(observer.query("select store_id from store_book where id = 501").execute())
                .iterator().next().getLong(0));
        assertEquals(0, await(client.save(target, UPDATE_ONLY, APPEND)).getAffectedRowCount(StoreBook.class));
    }

    @Test
    void uncheckedMissingChildIsIgnoredAndCheckedMissingChildReportsItsIdBeforeTheWrite() throws Exception {
        insertOwnedBook();
        var input = StoreDraft.$.produce(d -> d.setId(102L).setName("renamed").addIntoBooks(c -> c.setId(999L)));
        var checked = clientBuilder(false).setIdOnlyTargetCheckingLevel(IdOnlyTargetCheckingLevel.ALL).build();
        var error = assertThrows(CompletionException.class,
                () -> checked.save(input, UPDATE_ONLY, APPEND).toCompletableFuture().join());
        var missing = assertInstanceOf(SaveException.IllegalTargetId.class, error.getCause());
        assertEquals(List.of(999L), List.copyOf(missing.getTargetIds()));
        assertEquals("second",
                await(observer.query("select name from store where id=102").execute()).iterator().next().getString(0));

        for (boolean transferable : List.of(false, true)) {
            var client = clientBuilder(false).setTargetTransferable(transferable).build();
            var saved = await(client.save(input, UPDATE_ONLY, APPEND));
            assertEquals(0, saved.getAffectedRowCount(StoreBook.class));
            assertTrue(saved.getModifiedEntity().books().isEmpty());
        }
    }

    private void insertOwnedBook() throws Exception {
        await(observer.query("insert into store(name) values ('first'), ('second')").execute());
        await(observer.query("insert into store_book(name, store_id) values ('owned', 101)").execute());
    }
}
