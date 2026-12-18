package io.github.flynndi.jimmer.reactive.spring.postgres.event;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.sql.event.AssociationEvent;
import org.babyfish.jimmer.sql.event.EntityEvent;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.event.EventListener;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringContextTestSupport;
import reactor.core.publisher.Mono;

class MutationEventTest extends PostgresTestSupport {

    @EnableTransactionManagement
    static class Recorder {
        final List<String> events = new ArrayList<>();
        final List<Object> links = new ArrayList<>();
        boolean reject;

        @EventListener
        void changed(EntityEvent<SysUser> event) {
            events.add("write " + event.getId());
            if (reject)
                throw new IllegalArgumentException("veto");
        }

        @EventListener
        void unrelated(EntityEvent<Book> event) {
            fail("Generic payload type lost");
        }

        @TransactionalEventListener
        void committed(EntityEvent<SysUser> event) {
            events.add("commit " + event.getId());
        }

        @TransactionalEventListener(phase = TransactionPhase.AFTER_ROLLBACK)
        void rolledBack(EntityEvent<SysUser> event) {
            events.add("rollback " + event.getId());
        }

        @TransactionalEventListener
        void attached(AssociationEvent event) {
            if (event.getImmutableProp().equals(BookProps.AUTHORS.unwrap()))
                links.add(event.getAttachedTargetId());
        }
    }

    private AnnotationConfigApplicationContext context(String triggerType) {
        return SpringContextTestSupport.context(factory, ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(
                    SysUser.class, Book.class, BookStore.class, Author.class, Country.class));
            ctx.register(Recorder.class);
        }, "trigger-type", triggerType);
    }

    @Test
    void samePreparedWriteRegistersAgainstEachSubscriberTransaction() {
        try (var ctx = context("transaction-only")) {
            var sql = ctx.getBean(ReactorJSqlClient.class);
            var events = ctx.getBean(Recorder.class).events;
            var insert = sql.saveCommand(user(1)).setMode(INSERT_ONLY).execute().then();
            var rollback = new IllegalStateException("rollback");
            assertSame(rollback, assertThrows(IllegalStateException.class,
                    () -> await(tx.transactional(insert.then(Mono.error(rollback))))));
            assertEquals(List.of("write 1", "rollback 1"), events);
            events.clear();
            await(tx.transactional(insert.then(Mono.fromRunnable(() -> assertEquals(List.of("write 1"), events)))));
            assertEquals(List.of("write 1", "commit 1"), events);
        }
    }

    @Test
    void ordinaryListenerFailureRollsBackAndCannotFireAfterCommit() {
        try (var ctx = context("transaction-only")) {
            var sql = ctx.getBean(ReactorJSqlClient.class);
            var recorder = ctx.getBean(Recorder.class);
            recorder.reject = true;
            var failure = assertThrows(IllegalArgumentException.class,
                    () -> await(tx.transactional(sql.saveCommand(user(2)).setMode(INSERT_ONLY).execute())));
            assertEquals("veto", failure.getMessage());
            assertFalse(recorder.events.contains("commit 2"));
            assertNull(await(sql.findById(SysUser.class, 2L)));
        }
    }

    @Test
    void externalEventsHaveNoTransactionAndAssociationsUseTheMutationTransaction() {
        try (var ctx = context("both")) {
            var sql = ctx.getBean(ReactorJSqlClient.class);
            var recorder = ctx.getBean(Recorder.class);
            sql.getTriggers().fireEntityTableChange(null, user(3), "external");
            await(tx.transactional(sql.saveCommand(user(4)).setMode(INSERT_ONLY).execute()));
            assertEquals(List.of("write 3", "write 4", "commit 4"), recorder.events);
            await(db.sql("create table book_author_mapping(book_id uuid, author_id uuid, primary key(book_id, author_id))")
                    .then());
            var author = UUID.randomUUID();
            var link = sql.getAssociations(BookProps.AUTHORS).insert(UUID.randomUUID(), author);
            await(tx.transactional(link.doOnNext(count -> assertTrue(recorder.links.isEmpty()))));
            assertEquals(List.of(author), recorder.links);
        }
    }

    @Test
    void binlogOnlyDoesNotRequireTransactionsForObservedEntities() {
        try (var ctx = context("binlog-only")) {
            var sql = ctx.getBean(ReactorJSqlClient.class);
            await(sql.saveCommand(user(5)).setMode(INSERT_ONLY).execute());
            assertTrue(ctx.getBean(Recorder.class).events.isEmpty());
            sql.getTriggers().fireEntityTableChange(null, user(5), null);
            assertEquals(List.of("write 5"), ctx.getBean(Recorder.class).events);
        }
    }
}
