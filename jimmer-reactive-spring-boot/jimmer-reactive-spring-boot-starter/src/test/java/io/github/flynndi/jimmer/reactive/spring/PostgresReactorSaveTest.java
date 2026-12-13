package io.github.flynndi.jimmer.reactive.spring;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.SysUserProps;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import reactor.core.publisher.Mono;

class PostgresReactorSaveTest extends PostgresTestSupport {

    @Test
    void prebuiltCommandUsesSubscriberTransactionAndProjectsOnlyRequestedFields() {
        var client = client(factory, false);
        var input = user(1L);
        var insert = client.getEntities().saveCommand(input).setMode(INSERT_ONLY).setAssociatedModeAll(APPEND);
        var strict = insert.setTransactionRequired(true).setSaveReturningEnabled().setSaveResultReadsAllProperties()
                .execute(SysUserFetcher.$.account());
        var rollback = new IllegalStateException("rollback");
        assertThrows(IllegalStateException.class, () -> await(strict));
        assertSame(rollback, assertThrows(IllegalStateException.class,
                () -> await(tx.transactional(strict.then(Mono.error(rollback))))));
        assertNull(await(client.findById(SysUser.class, 1L)));

        var saved = await(tx.transactional(strict));
        assertEquals(1, saved.getAffectedRowCount(SysUser.class));
        assertSame(input, saved.getOriginalEntity());
        assertEquals("user1", saved.getModifiedEntity().account());
        assertFalse(ImmutableObjects.isLoaded(saved.getModifiedEntity(), SysUserProps.EMAIL));
        var patch = SysUserDraft.$.produce(input, d -> d.setDescription("changed"));
        assertEquals(1, await(client.save(patch, UPDATE_ONLY, APPEND)).getTotalAffectedRowCount());
        assertEquals("changed", await(client.getEntities().findOneById(SysUser.class, 1L)).description());
        assertThrows(UniqueConstraintViolation.class, () -> await(insert.execute()));
    }

    @Test
    void batchKeepsInputOrderAndReadsGeneratedIdsOnEverySubscription() {
        await(db.sql("alter table sys_user alter column id add generated always as identity").then());
        var client = client(factory, true);
        var users = List.of(SysUserDraft.$.produce(d -> d.setAccount("Z")),
                SysUserDraft.$.produce(d -> d.setAccount("A").setDescription("second")));
        var iterator = users.iterator();
        Iterable<SysUser> singlePass = () -> iterator;
        var save = client.saveEntitiesCommand(singlePass).setMode(INSERT_ONLY).setAssociatedModeAll(APPEND)
                .setSaveReturningEnabled().execute(SysUserFetcher.$.account());
        assertEquals(0L, countUsers());
        var result = await(tx.transactional(save));
        assertEquals(2, result.getAffectedRowCount(SysUser.class));
        for (int i = 0; i < users.size(); i++) {
            var item = result.getItems().get(i);
            assertSame(users.get(i), item.getOriginalEntity());
            assertEquals(users.get(i).account(), item.getModifiedEntity().account());
            assertEquals(i + 1L, item.getModifiedEntity().id());
        }
        assertThrows(UniqueConstraintViolation.class, () -> await(tx.transactional(save)));
        assertEquals(2L, countUsers());
        // Sequence advances survive rollback. The conflicting input ran once and its sibling never ran.
        assertEquals(3L, await(db.sql("select last_value from sys_user_id_seq").mapValue(Long.class).one()));
    }

    @Test
    void emptyBatchesDoNotBorrowEvenInStrictMode() {
        var client = client(new JimmerReactiveAutoConfigurationTest.Factory(), true);
        var save = client.getEntities().saveEntities(List.<SysUser> of(), INSERT_ONLY, APPEND);
        assertTrue(await(save).getItems().isEmpty());
        assertTrue(await(save).getItems().isEmpty());
        assertTrue(await(client.findByIds(SysUser.class, List.of())).isEmpty());
        assertEquals(0, await(client.deleteByIds(SysUser.class, List.of())).getTotalAffectedRowCount());
    }

    @Test
    void commandTranslatorsOverrideTheClientWithoutAffectingOtherSubscriptions() {
        record Conflict(String label) implements ReactiveExceptionTranslator<UniqueConstraintViolation> {
            @Override
            public Exception translate(UniqueConstraintViolation ex, Args args) {
                assertTrue(args.sql().toLowerCase().contains("insert"));
                return new IllegalArgumentException(label, ex);
            }
        }
        var client = ReactorJSqlClient.create(factory, clientBuilder(SysUser.class)
                .addExceptionTranslator(new Conflict("client")).build());
        var input = user(1L);
        var save = client.saveCommand(input).setMode(INSERT_ONLY);
        var ordinary = save.execute();
        var single = save.addExceptionTranslator(new Conflict("single")).execute();
        var batch = client.saveEntitiesCommand(List.of(input)).setMode(INSERT_ONLY)
                .addExceptionTranslator(new Conflict("batch")).execute();
        await(ordinary);
        assertEquals("single", assertThrows(IllegalArgumentException.class, () -> await(single)).getMessage());
        assertEquals("batch", assertThrows(IllegalArgumentException.class, () -> await(batch)).getMessage());
        assertEquals("client", assertThrows(IllegalArgumentException.class, () -> await(ordinary)).getMessage());
    }

    @Test
    void shortcutsKeepSinglePassInputsAcrossSubscriptions() {
        var client = client(factory, false);
        var entities = List.of(user(1L), user(2L)).iterator();
        var ids = List.of(2L, 1L).iterator();
        var remove = List.of(2L, 1L).iterator();
        var insert = client.saveEntities(() -> entities, INSERT_ONLY, APPEND);
        var read = client.findMapByIds(SysUser.class, () -> ids);
        Iterable<Long> deleteIds = () -> remove;
        var delete = client.deleteByIds(SysUser.class, deleteIds);
        for (int i = 0; i < 2; i++) {
            assertEquals(2, await(insert).getItems().size());
            assertEquals(2, await(read).size());
            assertEquals(2, await(delete).getTotalAffectedRowCount());
        }
    }

    private long countUsers() {
        return await(db.sql("select count(*) from sys_user").mapValue(Long.class).one());
    }
}
