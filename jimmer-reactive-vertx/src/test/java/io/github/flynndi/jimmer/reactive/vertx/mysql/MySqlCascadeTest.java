package io.github.flynndi.jimmer.reactive.vertx.mysql;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPSERT;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.vertx.MySqlTestSupport;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.sqlclient.DatabaseException;

class MySqlCascadeTest extends MySqlTestSupport {

    @BeforeEach
    void createTables() throws Exception {
        await(raw.query("create temporary table STORE(ID bigint auto_increment primary key, " +
                "NAME varchar(32), WEBSITE varchar(32)) auto_increment=101").execute());
        await(raw.query("create temporary table STORE_BOOK(ID bigint auto_increment primary key, " +
                "NAME varchar(32) unique, STORE_ID bigint not null) auto_increment=501").execute());
    }

    @Test
    void bindsTheGeneratedParentKeyBeforeWritingChildren() throws Exception {
        var client = clientBuilder(Store.class, StoreBook.class).build();
        var parent = StoreDraft.$.produce(d -> d.setName("parent").addIntoBooks(child -> child.setName("book")));
        var result = await(client.withConnection(db, bound -> bound.save(parent, INSERT_ONLY, APPEND)));
        var saved = result.getModifiedEntity();
        assertEquals(101L, saved.id());
        assertEquals(501L, saved.books().getFirst().id());
        assertEquals(saved.id(), saved.books().getFirst().store().id());
        assertEquals(2, result.getTotalAffectedRowCount());
        var row = await(raw.query("select STORE_ID from STORE_BOOK").execute()).iterator().next();
        assertEquals(101L, row.getLong(0));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void checksLaterRowsForLockedLookupsBeforeWritingAnyRow(boolean graph) throws Exception {
        var client = clientBuilder(Store.class, StoreBook.class).build();
        var first = StoreDraft.$.produce(d -> d.setId(1L).setName("first"));
        var patch = StoreDraft.$.produce(d -> {
            d.setId(2L).setWebsite("sparse");
            if (graph)
                d.setBooks(List.of());
        });
        var error = assertThrows(ExecutionException.class, () -> await(client.withConnection(db,
                bound -> bound.saveEntities(List.of(first, patch), UPSERT, APPEND))));
        assertInstanceOf(IllegalStateException.class, error.getCause());
        assertEquals(0, await(raw.query("select ID from STORE").execute()).size());
    }

    @Test
    void failedChildStopsItsSiblingsAndLeavesRollbackToTheCaller() throws Exception {
        await(raw.query("insert into STORE_BOOK(NAME,STORE_ID) values ('taken', 1)").execute());
        var client = clientBuilder(Store.class, StoreBook.class).build();
        var input = StoreDraft.$.produce(d -> d.setName("parent")
                .addIntoBooks(b -> b.setName("taken")).addIntoBooks(b -> b.setName("later")));
        var tx = await(raw.begin());
        try {
            var error = assertThrows(ExecutionException.class,
                    () -> await(client.withConnection(db, bound -> bound.save(input, INSERT_ONLY, APPEND))));
            assertInstanceOf(DatabaseException.class, error.getCause());
            assertTrue(db.isTransactionActive());
            assertEquals(1, await(raw.query("select ID from STORE").execute()).size());
            assertEquals(1, await(raw.query("select ID from STORE_BOOK").execute()).size());
        } finally {
            await(tx.rollback());
        }
        assertEquals(0, await(raw.query("select ID from STORE").execute()).size());
    }
}
