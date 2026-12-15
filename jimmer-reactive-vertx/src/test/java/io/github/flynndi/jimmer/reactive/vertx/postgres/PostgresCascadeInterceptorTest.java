package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.MERGE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.core.Future;

class PostgresCascadeInterceptorTest extends PostgresSaveSupport {

    private final DraftInterceptor<Store, StoreDraft> storeAudit = new DraftInterceptor<>() {
        @Override
        public void beforeSave(StoreDraft draft, Store original) {
            assertNull(original);
            draft.setWebsite("audited");
        }
    };

    @Test
    void appliesTheParentCallbackToTheInsertedRowAndReturnedGraph() throws Exception {
        var client = clientBuilder(false).addDraftInterceptor(storeAudit).build();
        var input = book("Orm");
        var saved = await(client.save(input, INSERT_ONLY, APPEND));
        assertSame(input, saved.getOriginalEntity());
        assertEquals("audited", saved.getModifiedEntity().store().website());
        var rows = await(observer.query("select website from store").execute());
        assertEquals("audited", rows.iterator().next().getString(0));
    }

    @Test
    void suppliesTheGeneratedParentIdToEachNewChild() throws Exception {
        var client = clientBuilder(false).addDraftInterceptor(new DraftInterceptor<StoreBook, StoreBookDraft>() {
            @Override
            public void beforeSaveAll(Collection<Item<StoreBook, StoreBookDraft>> items) {
                assertEquals(2, items.size());
                for (var item : items) {
                    assertNull(item.getOriginal());
                    var draft = item.getDraft();
                    draft.setName(draft.name() + "-" + draft.store().id());
                }
            }
        }).build();
        var input = StoreDraft.$.produce(d -> d.setName("parent")
                .addIntoBooks(b -> b.setName("A")).addIntoBooks(b -> b.setName("B")));
        var result = await(client.save(input, INSERT_ONLY, APPEND)).getModifiedEntity();
        assertEquals(List.of("A-101", "B-101"), result.books().stream().map(StoreBook::name).toList());
        var rows = await(observer.query("select name from store_book order by id").execute());
        assertEquals(List.of("A-101", "B-101"), rows.stream().map(row -> row.getString(0)).toList());
    }

    @Test
    void mergeSuppliesAndProtectsTheOwningReferenceDuringChildUpdates() throws Exception {
        await(observer.query("insert into store(name) values ('owner'),('other')").execute());
        await(observer.query("insert into store_book(name, store_id) values ('old',101)").execute());
        var client = clientBuilder(false).addDraftInterceptor(new DraftInterceptor<StoreBook, StoreBookDraft>() {
            @Override
            public void beforeSave(StoreBookDraft draft, StoreBook original) {
                assertNotNull(original);
                assertEquals(101L, draft.store().id());
                if (draft.name().equals("move")) {
                    draft.setStore(StoreDraft.$.produce(d -> d.setId(102L)));
                } else {
                    draft.setName(draft.name() + "-" + draft.store().id());
                }
            }
        }).build();
        var change = StoreDraft.$.produce(d -> d.setId(101L)
                .addIntoBooks(b -> b.setId(501L).setName("edited")));
        var result = await(client.save(change, UPDATE_ONLY, MERGE));
        assertEquals("edited-101", result.getModifiedEntity().books().getFirst().name());

        var move = StoreDraft.$.produce(d -> d.setId(101L)
                .addIntoBooks(b -> b.setId(501L).setName("move")));
        var failure = assertThrows(ExecutionException.class, () -> await(client.save(move, UPDATE_ONLY, MERGE)));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        var row = await(observer.query("select store_id, name from store_book where id=501").execute()).iterator().next();
        assertEquals(101L, row.getLong(0));
        assertEquals("edited-101", row.getString(1));
    }

    @Test
    void checksTheForeignKeySuppliedByTheCallback() throws Exception {
        var client = clientBuilder(false).setIdOnlyTargetCheckingLevel(IdOnlyTargetCheckingLevel.ALL)
                .addDraftInterceptor(new DraftInterceptor<StoreBook, StoreBookDraft>() {
                    @Override
                    public void beforeSave(StoreBookDraft draft, StoreBook original) {
                        draft.setStore(StoreDraft.$.produce(d -> d.setId(404L)));
                    }
                }).build();
        var input = StoreBookDraft.$.produce(d -> d.setName("missing"));
        var error = assertThrows(ExecutionException.class, () -> await(client.save(input, INSERT_ONLY, APPEND)));
        assertInstanceOf(SaveException.IllegalTargetId.class, error.getCause());
        assertTrue(statements.stream().noneMatch(sql -> sql.startsWith("insert")));
    }

    @Test
    void childFailureLetsTheCallerRollBackTheInsertedParent() throws Exception {
        var rejected = new IllegalStateException("invalid child");
        var client = clientBuilder(true).setConstraintViolationTranslatable(false)
                .addDraftInterceptor(new DraftInterceptor<StoreBook, StoreBookDraft>() {
                    @Override
                    public void beforeSave(StoreBookDraft draft, StoreBook original) {
                        assertEquals(101L, draft.store().id());
                        throw rejected;
                    }
                }).build();
        var input = StoreDraft.$.produce(d -> d.setName("parent").addIntoBooks(b -> b.setName("bad")));
        var work = pool.withTransaction(raw -> Future.fromCompletionStage(client.withConnection(
                new VertxReactiveConnection(raw), bound -> bound.save(input, INSERT_ONLY, APPEND))));
        assertSame(rejected, assertThrows(ExecutionException.class, () -> await(work)).getCause());
        assertEquals(1, statements.size());
        assertTrue(statements.getFirst().startsWith("insert into STORE("));
        assertEquals(0, await(observer.query("select id from store").execute()).size());
    }
}
