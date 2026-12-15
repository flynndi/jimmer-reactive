package io.github.flynndi.jimmer.reactive.vertx.postgres;

import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Set;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.github.flynndi.jimmer.reactive.vertx.model.save.*;
import io.vertx.core.Future;

class PostgresSaveFetcherTest extends PostgresSaveSupport {

    @Test
    void trimsCoveredInputWithoutASelectAndReadsDatabaseDefaultsOnTheWriteConnection() throws Exception {
        var client = client(true);
        var input = StoreDraft.$.produce(d -> d.setName("north").setWebsite("extra"));
        var saved = await(pool.withTransaction(raw -> Future.fromCompletionStage(
                client.withConnection(new VertxReactiveConnection(raw), bound -> bound.saveCommand(input)
                        .setMode(INSERT_ONLY).execute(StoreFetcher.$.name())))));
        assertSame(input, saved.getOriginalEntity());
        assertEquals("north", saved.getModifiedEntity().name());
        assertFalse(ImmutableObjects.isLoaded(saved.getModifiedEntity(), StoreProps.WEBSITE));
        assertEquals(1, saved.getTotalAffectedRowCount());
        assertEquals(1, statements.size());

        var missing = StoreDraft.$.produce(d -> d.setName("south"));
        var result = await(pool.withTransaction(raw -> Future.fromCompletionStage(
                client.withConnection(new VertxReactiveConnection(raw), bound -> bound.saveCommand(missing)
                        .setMode(INSERT_ONLY).execute(StoreFetcher.$.website())))));
        assertEquals("omitted", result.getModifiedEntity().website());
        assertFalse(ImmutableObjects.isLoaded(result.getModifiedEntity(), StoreProps.NAME));
        assertEquals(3, statements.size());
    }

    @Test
    void trimsCoveredParentFieldsWithoutReloadingOrChangingTheInput() throws Exception {
        var store = StoreDraft.$.produce(d -> d.setName("north").setWebsite("extra"));
        var input = StoreBookDraft.$.produce(d -> d.setName("book").setStore(store));
        var fetcher = StoreBookFetcher.$.store(StoreFetcher.$.name());
        var saved = await(client(false).saveCommand(input).setMode(INSERT_ONLY)
                .setAssociatedModeAll(APPEND).execute(fetcher));

        assertEquals(2, statements.size());
        assertEquals("north", saved.getModifiedEntity().store().name());
        assertFalse(ImmutableObjects.isLoaded(saved.getModifiedEntity(), StoreBookProps.NAME));
        assertFalse(ImmutableObjects.isLoaded(saved.getModifiedEntity().store(), StoreProps.WEBSITE));
        assertEquals("extra", saved.getOriginalEntity().store().website());
    }

    @Test
    void reloadsAnAppendedCollectionEvenWhenAllSuppliedChildrenMatchTheFetcher() throws Exception {
        await(observer.query("create table folder(id bigint generated always as identity primary key, " +
                "name text not null, parent_id bigint references folder)").execute());
        await(observer.query("insert into folder(name, parent_id) values ('root', null), ('existing', 1)").execute());
        var client = ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Folder.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool)).build();
        var input = FolderDraft.$.produce(d -> d.setId(1L).addIntoChildren(c -> c.setName("appended")));

        var result = await(client.saveCommand(input).setMode(UPDATE_ONLY).setAssociatedModeAll(APPEND)
                .execute(FolderFetcher.$.children(FolderFetcher.$.name())));

        assertEquals(Set.of("existing", "appended"),
                Set.copyOf(result.getModifiedEntity().children().stream().map(Folder::name).toList()));
        assertEquals(1, result.getTotalAffectedRowCount());
        assertEquals(1, input.children().size());
    }

    @Test
    void skipsTheRootUserFilterButAppliesTheAssociatedEntityFilter() throws Exception {
        await(observer.query("create table folder(id bigint generated always as identity primary key, " +
                "name text not null, parent_id bigint references folder)").execute());
        await(observer.query("""
                create function populate_folder() returns trigger language plpgsql as $$
                begin
                    insert into folder(name, parent_id) values ('visible', new.id), ('hidden', new.id);
                    return new;
                end $$""").execute());
        await(observer.query("create trigger children after insert on folder for each row when (new.parent_id is null) " +
                "execute function populate_folder()").execute());
        var client = ReactiveJSqlClient.newBuilder().setDialect(new PostgresDialect())
                .setEntityManager(new EntityManager(Folder.class))
                .setConnectionManager(VertxReactiveConnection.manager(pool))
                .addFilters(new Filter<FolderProps>() {
                    public void filter(FilterArgs<FolderProps> args) {
                        args.where(args.getTable().name().eq("visible"));
                    }
                }).setExecutor((connection, sql, args) -> {
                    statements.add(sql);
                    return ReactiveExecutor.DEFAULT.select(connection, sql, args);
                }).build();
        var input = FolderDraft.$.produce(d -> d.setName("hidden-root"));
        var fetcher = FolderFetcher.$.name().children(FolderFetcher.$.name());
        var saved = await(client.saveCommand(input).setMode(INSERT_ONLY).execute(fetcher)).getModifiedEntity();
        assertEquals(List.of("visible"), saved.children().stream().map(Folder::name).toList());
        assertEquals(3, statements.size());
        assertNull(await(client.findById(fetcher, saved.id())));
    }
}
