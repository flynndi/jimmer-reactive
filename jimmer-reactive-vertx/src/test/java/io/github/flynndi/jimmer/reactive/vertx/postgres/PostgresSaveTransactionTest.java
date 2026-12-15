package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreBookTable;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreDraft;
import io.vertx.core.Future;
import io.vertx.pgclient.PgException;

class PostgresSaveTransactionTest extends PostgresSaveSupport {

    private void seedDuplicate() throws Exception {
        await(observer.query("""
                with seed as (insert into store(name) values ('seed') returning id)
                insert into store_book(name, store_id) select 'duplicate', id from seed
                """).execute());
    }

    private void assertVisible(long stores, long books) throws Exception {
        var rows = await(observer.query("""
                select (select count(*) from store where name = 'new store'),
                       (select count(*) from store_book b join store s on b.store_id = s.id
                        where s.name = 'new store')
                """).execute());
        var counts = rows.iterator().next();
        assertEquals(stores, counts.getLong(0));
        assertEquals(books, counts.getLong(1));
    }

    private void assertBookConflict(ExecutionException failure) {
        var conflict = assertInstanceOf(UniqueConstraintViolation.class, failure.getCause());
        var pg = assertInstanceOf(PgException.class, conflict.getCause());
        assertEquals("23505", pg.getSqlState());
        assertEquals("store_book", pg.getTable());
        assertEquals(2, statements.size());
    }

    @Test
    void duplicateBookRollsBackNewStoreWithTheOuterTransaction() throws Exception {
        seedDuplicate();
        var client = client(true);
        var work = pool.withTransaction(raw -> Future.fromCompletionStage(
                client.withConnection(new VertxReactiveConnection(raw),
                        bound -> bound.save(book("duplicate"), INSERT_ONLY, APPEND))));
        assertBookConflict(assertThrows(ExecutionException.class, () -> await(work)));
        assertVisible(0, 0);
    }

    @Test
    void duplicateBookLeavesTheStoreCommittedWithoutATransaction() throws Exception {
        seedDuplicate();
        var work = client(true).saveCommand(book("duplicate"))
                .setMode(INSERT_ONLY).setAssociatedModeAll(APPEND)
                .setTransactionRequired(false).execute();
        assertBookConflict(assertThrows(ExecutionException.class, () -> await(work)));
        assertVisible(1, 0);
    }

    @Test
    void singleAndBatchCommandsInheritTheClientSettingAndCanOverrideItIndependently() throws Exception {
        await(observer.query("insert into store(id,name) overriding system value values (300,'existing')").execute());
        var duplicate = StoreDraft.$.produce(d -> d.setId(300L).setName("duplicate"));
        var builder = clientBuilder(false);
        var defaultClient = builder.build();
        var untranslated = builder.setConstraintViolationTranslatable(false).build();

        var single = defaultClient.saveCommand(duplicate).setMode(INSERT_ONLY);
        assertInstanceOf(PgException.class, failure(single.setConstraintViolationTranslatable(false).execute()));
        assertInstanceOf(UniqueConstraintViolation.class, failure(single.execute()));
        var batch = untranslated.saveEntitiesCommand(List.of(duplicate)).setMode(INSERT_ONLY);
        assertInstanceOf(UniqueConstraintViolation.class, failure(batch.setConstraintViolationTranslatable(true).execute()));
        assertInstanceOf(PgException.class, failure(batch.execute()));

        assertInstanceOf(UniqueConstraintViolation.class, failure(defaultClient.withConnection(
                new VertxReactiveConnection(observer), bound -> bound.saveEntities(List.of(duplicate), INSERT_ONLY, APPEND))));
        assertInstanceOf(PgException.class, failure(untranslated.withConnection(
                new VertxReactiveConnection(observer), bound -> bound.save(duplicate, INSERT_ONLY, APPEND))));
    }

    private static Throwable failure(CompletionStage<?> operation) {
        return assertThrows(ExecutionException.class, () -> await(operation)).getCause();
    }

    @Test
    void requiredTransactionRejectsTheFirstInsert() throws Exception {
        seedDuplicate();
        var work = client(true).save(book("duplicate"), INSERT_ONLY, APPEND);
        var failure = assertThrows(ExecutionException.class, () -> await(work));
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(statements.isEmpty());
        assertVisible(0, 0);
    }

    @Test
    void disablingTheGuardStillHonorsCallerRollbackAfterReadYourWrites() throws Exception {
        var client = client(true);
        var rollback = new IllegalStateException("rollback requested by caller");
        var table = StoreBookTable.$;
        var work = pool.withTransaction(raw -> {
            var inside = client.withConnection(new VertxReactiveConnection(raw), bound -> {
                var save = bound.saveCommand(book("new book"))
                        .setMode(INSERT_ONLY).setAssociatedModeAll(APPEND)
                        .setTransactionRequired(false).execute();
                return save.thenCompose(saved -> bound.createQuery(table)
                        .where(table.name().eq("new book"))
                        .select(table.id()).execute()
                        .thenAccept(ids -> assertEquals(List.of(saved.getModifiedEntity().id()), ids)));
            });
            return Future.fromCompletionStage(inside).map(ignored -> {
                throw rollback;
            });
        });

        var failure = assertThrows(ExecutionException.class, () -> await(work));
        assertSame(rollback, failure.getCause());
        assertEquals(3, statements.size());
        assertVisible(0, 0);
    }
}
