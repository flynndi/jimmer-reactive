package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPSERT;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.ImmutableObjects;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreDraft;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreFetcher;
import io.github.flynndi.jimmer.reactive.vertx.model.save.StoreProps;

class PostgresSaveProjectionTest extends PostgresSaveSupport {

    private void normalizeNames() throws Exception {
        await(observer.query("""
                create function normalize_name() returns trigger language plpgsql as $$
                begin new.name := upper(new.name); return new; end $$
                """).execute());
        await(observer.query("create trigger normalize before insert or update on store " +
                "for each row execute function normalize_name()").execute());
    }

    @Test
    void readsAllOnlyAppliesWhenAnExplicitFetcherRequestsColumns() throws Exception {
        normalizeNames();
        var client = clientBuilder(false).setDefaultSaveResultReadsAllProperties(true).build();
        var input = StoreDraft.$.produce(d -> d.setName("north"));
        var command = client.saveCommand(input).setMode(INSERT_ONLY);
        var sparse = await(command.execute()).getModifiedEntity();
        assertEquals("north", sparse.name());
        assertFalse(ImmutableObjects.isLoaded(sparse, StoreProps.WEBSITE));
        assertTrue(statements.getFirst().endsWith(" returning ID"), statements::toString);

        var full = await(command.execute(StoreFetcher.$.allTableFields())).getModifiedEntity();
        assertEquals("NORTH", full.name());
        assertEquals("omitted", full.website());
        assertFalse(ImmutableObjects.isLoaded(full, StoreProps.BOOKS));
        assertEquals("north", input.name());

        var names = StoreFetcher.$.name();
        var covered = await(command.setSaveResultReadsAllProperties(false).execute(names)).getModifiedEntity();
        assertEquals("north", covered.name());
        var partial = await(command.execute(names)).getModifiedEntity();
        assertEquals("NORTH", partial.name());
        assertFalse(ImmutableObjects.isLoaded(partial, StoreProps.WEBSITE));
        assertEquals(4, statements.size());
        assertTrue(statements.getLast().endsWith(" returning ID, NAME"), statements::toString);
    }

    @Test
    void upsertReturnsTheExistingValueOfAnOmittedColumnAfterConflict() throws Exception {
        normalizeNames();
        var client = clientBuilder(false).setDefaultSaveResultReadsAllProperties(true).build();
        var inserted = StoreDraft.$.produce(d -> d.setId(17L).setName("a").setWebsite("original"));
        var update = StoreDraft.$.produce(d -> d.setId(17L).setName("b"));
        assertEquals("a", await(client.save(inserted)).getModifiedEntity().name());
        var sparse = await(client.save(update)).getModifiedEntity();
        assertEquals("b", sparse.name());
        assertFalse(ImmutableObjects.isLoaded(sparse, StoreProps.WEBSITE));
        assertEquals(2, statements.size());
        assertTrue(statements.stream().allMatch(sql -> sql.endsWith(" returning ID")), statements::toString);

        var command = client.saveCommand(update);
        var fields = StoreFetcher.$.name().website();
        var known = await(command.setSaveResultReadsAllProperties(false).execute(fields)).getModifiedEntity();
        assertEquals("b", known.name());
        assertEquals("original", known.website());
        assertTrue(statements.getLast().endsWith(" returning ID, WEBSITE"), statements::toString);
        var changed = await(command.execute(fields)).getModifiedEntity();
        assertEquals("B", changed.name());
        assertEquals("original", changed.website());
        assertEquals(4, statements.size());
        assertTrue(statements.stream().allMatch(sql -> sql.contains(" on conflict")), statements::toString);
        assertTrue(statements.getLast().endsWith(" returning ID, NAME, WEBSITE"), statements::toString);
    }

    @Test
    void updateKeepsTheAssignedNameUnlessAllRequestedFieldsAreRead() throws Exception {
        normalizeNames();
        await(observer.query("insert into store(name) values ('old')").execute());
        var patch = StoreDraft.$.produce(d -> d.setId(101L).setName("new"));
        var command = client(false).saveCommand(patch).setMode(UPDATE_ONLY);
        var fields = StoreFetcher.$.name().website();
        var saved = await(command.execute(fields)).getModifiedEntity();
        assertEquals("new", saved.name());
        assertEquals("omitted", saved.website());
        var refreshed = await(command.setSaveResultReadsAllProperties().execute(fields)).getModifiedEntity();
        assertEquals("NEW", refreshed.name());
        assertEquals("omitted", refreshed.website());
        assertEquals(List.of(
                "update STORE set NAME = $1 where ID = $2 returning ID, WEBSITE",
                "update STORE set NAME = $1 where ID = $2 returning ID, NAME, WEBSITE"), statements);
    }

    @Test
    void updatesByIdInOneStatementOrReadsBackOnTheWriteConnection() throws Exception {
        await(observer.query("insert into store(name) values ('old')").execute());
        var connections = new ArrayList<ReactiveConnection>();
        var client = clientBuilder(false).setDefaultSaveReturningEnabled(false).setExecutor(new ReactiveExecutor() {
            @Override
            public CompletionStage<ReactiveResultSet> select(ReactiveConnection con, String sql, List<Object> args) {
                statements.add(sql);
                connections.add(con);
                return DEFAULT.select(con, sql, args);
            }

            @Override
            public CompletionStage<Integer> update(ReactiveConnection con, String sql, List<Object> args) {
                statements.add(sql);
                connections.add(con);
                return DEFAULT.update(con, sql, args);
            }
        }).build();
        var patch = StoreDraft.$.produce(d -> d.setId(101L).setName("updated"));
        var command = client.saveCommand(patch).setMode(UPDATE_ONLY);
        var fetcher = StoreFetcher.$.website();
        var returned = await(command.setSaveReturningEnabled().execute(fetcher)).getModifiedEntity();
        assertEquals(List.of("update STORE set NAME = $1 where ID = $2 returning ID, WEBSITE"), statements);
        assertEquals("omitted", returned.website());
        assertFalse(ImmutableObjects.isLoaded(returned, StoreProps.NAME));

        var reloaded = await(command.execute(fetcher)).getModifiedEntity();
        assertEquals(returned, reloaded);
        assertEquals(3, statements.size());
        assertEquals("update STORE set NAME = $1 where ID = $2", statements.get(1));
        assertTrue(statements.getLast().startsWith("select "), statements::toString);
        assertSame(connections.get(1), connections.get(2));

        var missing = StoreDraft.$.produce(patch, d -> d.setId(999L));
        var rejected = await(client.saveCommand(missing).setMode(UPDATE_ONLY).setSaveReturningEnabled().execute(fetcher));
        assertFalse(rejected.isAccepted());
        assertSame(missing, rejected.getModifiedEntity());
        assertEquals(4, statements.size());
    }

    @Test
    void mixedShapesOnlyReturnUnassignedColumnsForEachInputInEitherOrder() throws Exception {
        normalizeNames();
        await(observer.query("insert into store(name) values ('old1'), ('old2')").execute());
        var client = client(false);
        var full = StoreDraft.$.produce(d -> d.setId(101L).setName("full").setWebsite("explicit"));
        var sparse = StoreDraft.$.produce(d -> d.setId(102L).setName("sparse"));
        for (var mode : List.of(UPDATE_ONLY, UPSERT)) {
            for (var inputs : List.of(List.of(full, sparse), List.of(sparse, full))) {
                statements.clear();
                var rows = await(client.saveEntitiesCommand(inputs).setMode(mode)
                        .execute(StoreFetcher.$.name().website())).getItems();
                for (int i = 0; i < inputs.size(); i++) {
                    var saved = rows.get(i).getModifiedEntity();
                    assertEquals(inputs.get(i).id(), saved.id());
                    assertEquals(inputs.get(i).name(), saved.name());
                    assertEquals(saved.id() == 101L ? "explicit" : "omitted", saved.website());
                }
                // The recorder sees only statements that return rows. The fully loaded UPDATE has none.
                assertEquals(mode == UPDATE_ONLY ? 1 : 2, statements.size(), statements::toString);
                assertEquals(1, statements.stream().filter(sql -> sql.endsWith(" returning ID, WEBSITE")).count());
                if (mode == UPSERT) {
                    assertTrue(statements.get(inputs.indexOf(full)).endsWith(" returning ID"), statements::toString);
                }
            }
        }
    }

    @Test
    void readBackOnlyReplacesIncompleteItemsWhenTwoUpdatesShareAnId() throws Exception {
        await(observer.query("insert into store(name) values ('old')").execute());
        var full = StoreDraft.$.produce(d -> d.setId(101L).setName("first").setWebsite("site"));
        var sparse = StoreDraft.$.produce(d -> d.setId(101L).setName("second"));
        var rows = await(client(false).saveEntitiesCommand(List.of(full, sparse)).setMode(UPDATE_ONLY)
                .setSaveReturningEnabled(false).execute(StoreFetcher.$.name().website())).getItems();
        assertEquals("first", rows.getFirst().getModifiedEntity().name());
        assertEquals("second", rows.getLast().getModifiedEntity().name());
        assertEquals("site", rows.getLast().getModifiedEntity().website());
        assertEquals(1, statements.size());
    }

    @Test
    void disablingReturningStillRetrievesTheGeneratedIdAndBatchesTheFallbackRead() throws Exception {
        normalizeNames();
        var client = clientBuilder(false).setDefaultSaveReturningEnabled(false).build();
        var first = StoreDraft.$.produce(d -> d.setName("first"));
        var second = StoreDraft.$.produce(d -> d.setName("second").setWebsite(null));
        var fields = StoreFetcher.$.allTableFields();
        var result = await(client.saveCommand(first).setMode(INSERT_ONLY).setSaveResultReadsAllProperties().execute(fields));
        assertEquals(101L, result.getModifiedEntity().id());
        assertEquals("omitted", result.getModifiedEntity().website());
        assertEquals(2, statements.size());
        assertTrue(statements.getFirst().endsWith(" returning ID"), statements::toString);

        var command = client.saveEntitiesCommand(List.of(first, second)).setMode(INSERT_ONLY)
                .setSaveResultReadsAllProperties();
        var sparse = await(command.execute()).getItems();
        assertEquals("first", sparse.getFirst().getModifiedEntity().name());
        assertFalse(ImmutableObjects.isLoaded(sparse.getFirst().getModifiedEntity(), StoreProps.WEBSITE));
        assertEquals(2, statements.size());
        var readBack = await(command.execute(fields));
        assertEquals("FIRST", readBack.getItems().getFirst().getModifiedEntity().name());
        assertEquals("omitted", readBack.getItems().getFirst().getModifiedEntity().website());
        assertNull(readBack.getItems().getLast().getModifiedEntity().website());
        assertEquals(3, statements.size()); // The recorder sees SELECTs, not the driver's batch call.
        var rows = await(command.setSaveReturningEnabled().execute(StoreFetcher.$.website())).getItems();
        assertEquals("omitted", rows.getFirst().getModifiedEntity().website());
        assertFalse(ImmutableObjects.isLoaded(rows.getFirst().getModifiedEntity(), StoreProps.NAME));
        assertNull(rows.getLast().getModifiedEntity().website());
        assertEquals(3, statements.size());
    }
}
