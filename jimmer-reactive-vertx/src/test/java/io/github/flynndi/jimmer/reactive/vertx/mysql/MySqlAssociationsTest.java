package io.github.flynndi.jimmer.reactive.vertx.mysql;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.model.filter.File;
import org.babyfish.jimmer.sql.model.filter.FileProps;
import org.babyfish.jimmer.sql.model.filter.User;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.vertx.MySqlTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.model.save.Folder;
import io.github.flynndi.jimmer.reactive.vertx.model.save.FolderDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.FolderProps;

class MySqlAssociationsTest extends MySqlTestSupport {

    private void createLinks() throws Exception {
        await(raw.query("create temporary table FILE_USER_MAPPING(FILE_ID bigint, USER_ID bigint, " +
                "primary key(FILE_ID, USER_ID), unique(USER_ID))").execute());
        await(raw.query("insert into FILE_USER_MAPPING values (1, 7), (1, 8), (2, 9)").execute());
    }

    @Test
    void replacementRetainsTheWholeTargetSetAndDoesNotSwallowOtherUniqueConflicts() throws Exception {
        createLinks();
        var client = clientBuilder(File.class, User.class).setDefaultBatchSize(2).build();
        var ids = List.of(7L, 10L, 11L, 7L);
        var changed = await(
                client.withConnection(db, bound -> bound.getAssociations(FileProps.USERS).replaceAll(List.of(1L), ids)));
        assertEquals(3, changed);
        var rows = await(raw.query("select USER_ID from FILE_USER_MAPPING order by USER_ID").execute());
        assertEquals(List.of(7L, 9L, 10L, 11L), rows.stream().map(row -> row.getLong(0)).toList());
        var ex = assertThrows(ExecutionException.class,
                () -> await(client.withConnection(db, bound -> bound.getAssociations(FileProps.USERS).insertIfAbsent(1L, 9L))));
        assertInstanceOf(org.babyfish.jimmer.sql.exception.ExecutionException.class, ex.getCause());
    }

    @Test
    void notifiesOnlyChangedPairsAndRejectsUnidentifiableDeletesBeforeWriting() throws Exception {
        createLinks();
        var client = clientBuilder(File.class, User.class).build();
        var changes = new ArrayList<AssociationEvent>();
        client.getTriggers().addAssociationListener(FileProps.USERS, changes::add);
        var tx = await(raw.begin());
        try {
            var count = await(client.withConnection(db, bound -> bound.getAssociations(FileProps.USERS)
                    .insertAllIfAbsent(List.of(1L), List.of(7L, 10L, 10L))));
            assertEquals(1, count);
            var deleted = await(client.withConnection(db, bound -> bound.getAssociations(FileProps.USERS)
                    .reverse().deleteAll(List.of(7L, 42L), List.of(1L))));
            assertEquals(1, deleted);
            var ex = assertThrows(ExecutionException.class,
                    () -> await(client.withConnection(db, bound -> bound.getAssociations(FileProps.USERS).replace(1L, 42L))));
            assertInstanceOf(UnsupportedOperationException.class, ex.getCause());
            assertEquals(2, await(raw.query("select 1 from FILE_USER_MAPPING where USER_ID in (8, 10)").execute()).size());
            assertEquals(List.of(new AssociationEvent(FileProps.USERS.unwrap(), 1L, null, 10L, null),
                    new AssociationEvent(FileProps.USERS.unwrap(), 1L, 7L, null, null)), changes);
        } finally {
            await(tx.rollback());
        }
        var rows = await(raw.query("select USER_ID from FILE_USER_MAPPING order by USER_ID").execute());
        assertEquals(List.of(7L, 8L, 9L), rows.stream().map(row -> row.getLong(0)).toList());
    }

    @Test
    void replacementKeepsARequestedChildAttachedAfterTheOwnershipProbe() throws Exception {
        await(raw.query("create temporary table FOLDER(ID bigint primary key, NAME varchar(20), PARENT_ID bigint)").execute());
        await(raw.query("insert into FOLDER values (1,'root',null),(2,'remove',1)").execute());
        var input = FolderDraft.$.produce(d -> d.setId(1).addIntoChildren(c -> c.setId(99)));
        var client = clientBuilder(Folder.class).setTargetTransferable(true).setExecutor((connection, sql, args) -> {
            var read = ReactiveExecutor.DEFAULT.select(connection, sql, args);
            if (!args.contains(99L))
                return read;
            // Reproduce a late attachment between the ownership read and the conditional UPDATE.
            return read.thenCompose(snapshot -> connection.update("insert into FOLDER values (99,'late',1)", List.of())
                    .thenApply(ignored -> snapshot));
        }).build();
        var result = await(client.withConnection(db, bound -> bound.save(input, UPDATE_ONLY, REPLACE)));
        assertEquals(1, result.getAffectedRowCount(Folder.class));
        var rows = await(raw.query("select ID from FOLDER where PARENT_ID = 1").execute());
        assertEquals(List.of(99L), rows.stream().map(row -> row.getLong(0)).toList());
    }

    @Test
    void childMoveSkipsMissingIdsAndReportsOnlyRealChanges() throws Exception {
        await(raw.query("create temporary table FOLDER(ID bigint unsigned primary key, NAME varchar(20), PARENT_ID bigint)")
                .execute());
        await(raw.query("insert into FOLDER values (1,'new',null),(2,'old',null),(3,'moved',2),(4,'removed',1)").execute());
        var input = FolderDraft.$.produce(d -> d.setId(1).addIntoChildren(c -> c.setId(3)).addIntoChildren(c -> c.setId(99)));
        var client = clientBuilder(Folder.class).setTargetTransferable(true).build();
        var changes = new ArrayList<AssociationEvent>();
        for (boolean listen : List.of(false, true)) {
            if (listen)
                client.getTriggers().addAssociationListener(FolderProps.PARENT, changes::add);
            var tx = await(raw.begin());
            try {
                var result = await(client.withConnection(db, bound -> bound.save(input, UPDATE_ONLY, REPLACE)));
                assertEquals(2, result.getAffectedRowCount(Folder.class));
                assertEquals(List.of(3L), result.getModifiedEntity().children().stream().map(Folder::id).toList());
                assertEquals(1L, await(raw.query("select PARENT_ID from FOLDER where ID = 3").execute())
                        .iterator().next().getLong(0));
            } finally {
                await(tx.rollback());
            }
        }
        assertEquals(List.of(new AssociationEvent(FolderProps.PARENT.unwrap(), 3L, 2L, 1L, null),
                new AssociationEvent(FolderProps.PARENT.unwrap(), 4L, 1L, null, null)), changes);
    }
}
