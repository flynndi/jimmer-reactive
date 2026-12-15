package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.REPLACE;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserProps;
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

class PostgresSaveConfigTest extends PostgresConfigTestSupport {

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
}
