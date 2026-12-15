package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserFetcher;
import org.babyfish.jimmer.sql.model.inheritance.singletable.*;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;

class PostgresSaveResultConfigTest extends PostgresConfigTestSupport {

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
