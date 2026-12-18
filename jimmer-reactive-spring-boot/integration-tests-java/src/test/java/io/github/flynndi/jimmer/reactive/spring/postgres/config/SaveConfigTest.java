package io.github.flynndi.jimmer.reactive.spring.postgres.config;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.SysUserProps;
import org.babyfish.jimmer.sql.model.inheritance.singletable.*;
import org.babyfish.jimmer.sql.model.wild.DissociationChild;
import org.babyfish.jimmer.sql.model.wild.DissociationParent;
import org.babyfish.jimmer.sql.model.wild.DissociationParentDraft;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.dao.DataIntegrityViolationException;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.model.issue888.Item;
import io.github.flynndi.jimmer.reactive.spring.model.issue888.Structure;
import io.github.flynndi.jimmer.reactive.spring.model.issue888.StructureDraft;

class SaveConfigTest extends ConfigTestSupport {

    @Test
    void requiresASpringTransactionAndAllowsCommandLevelConflictTranslation() {
        try (var context = application(new Class<?>[] { SysUser.class },
                "constraint-violation-translatable", "false", "mutation-transaction-required", "true")) {
            var client = context.getBean(ReactorJSqlClient.class);
            var first = client.save(user(1L));
            assertThrows(IllegalStateException.class, () -> await(first));
            assertTrue(statements.isEmpty());
            await(tx.transactional(first));
            var conflict = client.saveCommand(SysUserDraft.$.produce(user(2L), d -> d.setAccount("user1")));
            assertThrows(DataIntegrityViolationException.class, () -> await(tx.transactional(conflict.execute())));
            var translated = conflict.setConstraintViolationTranslatable(true).execute();
            var failure = assertThrows(SaveException.NotUnique.class, () -> await(tx.transactional(translated)));
            assertTrue(failure.isMatched(SysUserProps.ACCOUNT));
        }
    }

    @Test
    void checksMissingIdBeforeTransferAndLeavesOmittedChildrenInPlace() {
        await(db.sql("""
                create table issue888_structure(id bigint primary key, name text);
                create table issue888_item(id bigint primary key, structure_id bigint);
                insert into issue888_structure values (1,'old'), (2,'new');
                insert into issue888_item values (10,1)
                """).then());
        try (var context = application(new Class<?>[] { Structure.class, Item.class },
                "default-dissociation-action-checkable", "false",
                "id-only-target-checking-level", "ALL", "target-transferable", "true")) {
            var client = context.getBean(ReactorJSqlClient.class);
            var missing = StructureDraft.$.produce(d -> d.setId(2L).setName("wrong").addIntoItems(i -> i.setId(99L)));
            var error = assertThrows(SaveException.IllegalTargetId.class,
                    () -> await(client.save(missing, UPDATE_ONLY, APPEND)));
            assertEquals(List.of(99L), List.copyOf(error.getTargetIds()));
            assertEquals("new", await(db.sql("select name from issue888_structure where id=2").mapValue(String.class).one()));

            var moved = StructureDraft.$.produce(d -> d.setId(2L).addIntoItems(i -> i.setId(10L)));
            assertEquals(1, await(tx.transactional(client.save(moved, UPDATE_ONLY, APPEND))).getAffectedRowCount(Item.class));
            var empty = StructureDraft.$.produce(d -> d.setId(2L).setItems(List.of()));
            assertEquals(0, await(client.save(empty, UPDATE_ONLY, REPLACE)).getAffectedRowCount(Item.class));
            assertEquals(2L, await(db.sql("select structure_id from issue888_item").mapValue(Long.class).one()));
        }
    }

    @ParameterizedTest
    @CsvSource({ "0,true", "2,false" })
    void controlsChildIdSelectionAndLogicalDeletion(int joinCount, boolean logical) {
        await(db.sql("""
                create table dissociation_parent(id bigint primary key, name text);
                create table dissociation_child(id bigint primary key, parent_id bigint references dissociation_parent,
                    deleted boolean not null);
                insert into dissociation_parent values (1,'one');
                insert into dissociation_child values (10,1,false), (11,1,true)
                """).then());
        try (var context = application(new Class<?>[] { DissociationParent.class, DissociationChild.class },
                "max-command-join-count", Integer.toString(joinCount),
                "dissociation-logical-delete-enabled", Boolean.toString(logical))) {
            var client = context.getBean(ReactorJSqlClient.class);
            var empty = DissociationParentDraft.$.produce(d -> d.setId(1L).setName("changed").setChildren(List.of()));
            var result = await(tx.transactional(client.save(empty, UPDATE_ONLY, REPLACE)));
            assertEquals(logical ? 1 : 2, result.getAffectedRowCount(DissociationChild.class));
            assertEquals(joinCount == 0, statements.stream()
                    .anyMatch(sql -> sql.startsWith("select ") && sql.contains("from DISSOCIATION_CHILD")),
                    statements::toString);
            var deleted = await(db.sql("select deleted from dissociation_child order by id").mapValue(Boolean.class)
                    .all().collectList());
            assertEquals(logical ? List.of(true, true) : List.of(), deleted);
        }
    }

    @Test
    void commandOverridesDoNotMutateTheConfiguredReturningAndReadBackDefaults() {
        await(db.sql("""
                insert into sys_user(id, account) values (1,'before');
                create function normalize_account() returns trigger language plpgsql as $$
                begin new.account := upper(new.account); return new; end $$;
                create trigger normalize_account before update on sys_user for each row execute function normalize_account()
                """).then());
        try (var context = application(new Class<?>[] { SysUser.class },
                "default-save-returning-enabled", "false", "default-save-result-reads-all-properties", "true")) {
            var client = context.getBean(ReactorJSqlClient.class);
            var patch = SysUserDraft.$.produce(d -> d.setId(1L).setAccount("after"));
            var command = client.saveCommand(patch).setMode(UPDATE_ONLY);
            var fields = SysUserFetcher.$.account();
            var covered = command.setSaveResultReadsAllProperties(false);
            assertEquals("after", await(covered.execute(fields)).getModifiedEntity().account());
            assertEquals(1, statements.size());
            assertFalse(statements.getLast().contains(" returning "), statements::toString);

            var returning = command.setSaveReturningEnabled();
            assertEquals("AFTER", await(returning.execute(fields)).getModifiedEntity().account());
            assertEquals(2, statements.size());
            assertTrue(statements.getLast().contains(" returning ID, ACCOUNT"), statements::toString);

            assertEquals("AFTER", await(command.execute(fields)).getModifiedEntity().account());
            assertEquals(4, statements.size());
            assertFalse(statements.get(2).contains(" returning "), statements::toString);
            assertTrue(statements.getLast().startsWith("select "), statements::toString);
        }
    }

    @Test
    void allowsSubtypeChangesUnlessTheCommandProtectsTheDiscriminator() {
        await(db.sql("""
                create table client(id bigint generated always as identity primary key,
                    client_type text not null, name text not null, tax_code text, first_name text, last_name text)
                """).then());
        try (var context = application(new Class<?>[] { Client.class, Organization.class, Person.class },
                "default-type-change-allowed", "true")) {
            var client = context.getBean(ReactorJSqlClient.class);
            var org = OrganizationDraft.$.produce(d -> d.setId(1L).setName("Acme").setTaxCode("TAX"));
            var person = PersonDraft.$.produce(d -> d.setId(1L).setName("Ann").setFirstName("Ann").setLastName("Smith"));
            await(client.save(org));
            var change = client.saveCommand(person).setMode(UPDATE_ONLY);
            assertFalse(await(change.setTypeChangeAllowed(false).execute()).isAccepted());
            assertEquals("TAX", await(client.findOneById(Organization.class, 1L)).taxCode());
            assertTrue(await(change.execute()).isAccepted());
            assertNull(await(client.findById(Organization.class, 1L)));
            assertEquals("Ann", await(client.findOneById(Person.class, 1L)).firstName());
        }
    }
}
