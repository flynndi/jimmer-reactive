package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.model.inheritance.singletable.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class PostgresInheritanceSaveTest extends PostgresSaveSupport {

    private final Organization organization = OrganizationDraft.$.produce(d ->
            d.setId(100L).setName("Acme").setTaxCode("TAX"));
    private final Person person = PersonDraft.$.produce(d ->
            d.setId(100L).setName("Ann").setFirstName("Ann").setLastName("Smith"));

    @BeforeEach
    void createClients() throws Exception {
        await(observer.query("""
                create table client (
                    id bigint generated always as identity primary key,
                    client_type text not null, name text not null,
                    tax_code text, first_name text, last_name text
                )
                """).execute());
    }

    private ReactiveJSqlClient.Builder builder() {
        return clientBuilder(false, Client.class, Organization.class, Person.class);
    }

    @Test
    void discriminatorIsDerivedForInsertAndGuardsUpdates() throws Exception {
        var client = builder().build();
        var input = OrganizationDraft.$.produce(d -> d.setName("New").setTaxCode("T"));
        var inserted = await(client.saveCommand(input).setMode(SaveMode.INSERT_ONLY).execute());
        long id = inserted.getModifiedEntity().id();
        var fetched = await(client.findById(Organization.class, id));
        assertEquals("ORG", fetched.type());
        assertEquals("T", fetched.taxCode());
        assertNull(await(client.findById(Person.class, id)));

        var patch = OrganizationDraft.$.produce(d -> d.setId(id).setTaxCode("updated"));
        assertTrue(await(client.saveCommand(patch).setMode(SaveMode.UPDATE_ONLY).execute()).isAccepted());
        assertEquals("updated", await(client.findById(Organization.class, id)).taxCode());
    }

    @Test
    void batchInsertDerivesDiscriminatorsAndRejectsAnInconsistentInputBeforeWriting() throws Exception {
        var client = builder().build();
        var other = PersonDraft.$.produce(person, d -> d.setId(101L));
        var invalid = PersonDraft.$.produce(other, d ->
                ((DraftSpi) d).__set(ClientProps.TYPE.unwrap().getId(), "ORG"));
        var failure = assertThrows(ExecutionException.class, () ->
                await(client.saveEntitiesCommand(List.of(person, invalid)).setMode(SaveMode.INSERT_ONLY).execute()));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        var inserted = await(client.saveEntitiesCommand(List.of(person, other)).setMode(SaveMode.INSERT_ONLY).execute());
        assertEquals(2, inserted.getAffectedRowCount(Person.class));
        assertEquals("Person", await(client.findById(Person.class, 101L)).type());
    }

    @Test
    void changingTypeWithAnInterceptorKeepsTheIdButNeverPassesASiblingAsOriginal() throws Exception {
        var seen = new ArrayList<String>();
        var builder = builder().addDraftInterceptor(new DraftInterceptor<Person, PersonDraft>() {
            @Override
            public Collection<TypedProp<Person, ?>> dependencies() {
                return List.of(PersonProps.FIRST_NAME);
            }

            @Override
            public void beforeSave(PersonDraft draft, Person original) {
                seen.add(original == null ? "new" : original.firstName());
                draft.setLastName("intercepted");
            }
        });
        var guarded = builder.build();
        await(guarded.save(organization));
        assertFalse(await(guarded.save(person)).isAccepted());
        assertTrue(seen.isEmpty());

        var allowed = builder.setDefaultTypeChangeAllowed(true).build();
        assertFalse(await(allowed.saveCommand(person).setTypeChangeAllowed(false).execute()).isAccepted());
        var command = guarded.saveCommand(person);
        var replace = command.setTypeChangeAllowed().setMode(SaveMode.UPDATE_ONLY);
        assertFalse(await(command.execute()).isAccepted());
        assertFalse(await(replace.setMode(SaveMode.INSERT_IF_ABSENT).execute()).isAccepted());
        assertTrue(seen.isEmpty());
        assertTrue(await(replace.execute()).isAccepted());
        assertEquals("intercepted", await(allowed.findById(Person.class, 100L)).lastName());
        assertTrue(await(allowed.save(person)).isAccepted());
        assertEquals(List.of("new", "Ann"), seen);
    }

    @Test
    void batchTypeOverridesPreserveTheOriginalCommandAndInsertIfAbsent() throws Exception {
        var guarded = builder().build();
        var allowed = builder().setDefaultTypeChangeAllowed(true).build();
        await(guarded.save(organization));
        var second = PersonDraft.$.produce(person, d -> d.setId(101L));
        var batch = guarded.saveEntitiesCommand(List.of(person, second));
        var replace = batch.setTypeChangeAllowed();
        var inserted = await(replace.setMode(SaveMode.INSERT_IF_ABSENT).execute());
        assertFalse(inserted.getItems().getFirst().isAccepted());
        assertTrue(inserted.getItems().getLast().isAccepted());
        assertFalse(await(batch.execute()).getItems().getFirst().isAccepted());
        assertEquals("TAX", await(guarded.findById(Organization.class, 100L)).taxCode());
        assertEquals(2, await(replace.execute()).getAffectedRowCount(Person.class));
        assertEquals("Smith", await(guarded.findById(Person.class, 100L)).lastName());

        var restore = allowed.saveEntitiesCommand(List.of(organization)).setMode(SaveMode.UPDATE_ONLY);
        var rejected = await(restore.setTypeChangeAllowed(false).execute());
        assertFalse(rejected.getItems().getFirst().isAccepted());
        assertEquals(0, rejected.getAffectedRowCount(Organization.class));
        assertTrue(await(restore.execute()).getItems().getFirst().isAccepted());
        assertEquals("TAX", await(allowed.findById(Organization.class, 100L)).taxCode());
    }

    @Test
    void differentTypeIsRejectedByDefaultIncludingSparseUpsert() throws Exception {
        var client = builder().build();
        assertTrue(await(client.save(organization)).isAccepted());
        assertFalse(await(client.saveCommand(person).setMode(SaveMode.UPDATE_ONLY).execute()).isAccepted());
        assertFalse(await(client.save(person)).isAccepted());
        var patch = PersonDraft.$.produce(d -> d.setId(100L).setLastName("Smith"));
        assertFalse(await(client.save(patch)).isAccepted());
        var stored = await(client.findById(Organization.class, 100L));
        assertEquals("Acme", stored.name());
        assertEquals("TAX", stored.taxCode());
    }

    @Test
    void changeClearsOnlyColumnsOutsideTheNewTypeAndInsertIfAbsentNeverChangesType() throws Exception {
        var client = builder().setDefaultTypeChangeAllowed(true).build();
        await(client.save(organization));
        assertFalse(await(client.saveCommand(person).setMode(SaveMode.INSERT_IF_ABSENT).execute()).isAccepted());
        assertEquals("TAX", await(client.findById(Organization.class, 100L)).taxCode());

        var incomplete = PersonDraft.$.produce(d -> d.setId(100L).setLastName("partial"));
        assertFalse(await(client.saveCommand(incomplete).setMode(SaveMode.UPDATE_ONLY).execute()).isAccepted());
        assertTrue(await(client.save(person)).isAccepted());
        assertTrue(await(client.saveCommand(incomplete).setMode(SaveMode.UPDATE_ONLY).execute()).isAccepted());
        var converted = await(client.findById(Person.class, 100L));
        assertEquals("Person", converted.type());
        assertEquals("partial", converted.lastName());
        assertEquals("Ann", converted.firstName());
        assertNull(await(observer.query("select tax_code from client").execute()).iterator().next().getString(0));

        var patch = OrganizationDraft.$.produce(d -> d.setId(100L).setTaxCode("new"));
        assertTrue(await(client.saveCommand(patch).setMode(SaveMode.UPDATE_ONLY).execute()).isAccepted());
        var stored = await(client.findById(Organization.class, 100L));
        assertEquals("Ann", stored.name());
        assertEquals("new", stored.taxCode());
        var row = await(observer.query("select first_name, last_name from client").execute()).iterator().next();
        assertNull(row.getString(0));
        assertNull(row.getString(1));
    }
}
